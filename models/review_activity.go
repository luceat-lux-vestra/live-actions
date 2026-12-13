package models

import (
	"encoding/json"
	"errors"
	"strings"
	"time"
)

// ReviewActivity records evidence, not a matched execution. Comment text is not retained.
type ReviewActivity struct {
	ID         int64           `json:"id"`
	Repository CheckRepository `json:"repository"`
	PR         int64           `json:"pr"`
	Provider   string          `json:"provider"`
	Actor      string          `json:"actor"`
	Kind       string          `json:"kind"`
	Mode       string          `json:"mode"`
	EventType  string          `json:"event_type"`
	SourceID   int64           `json:"source_id"`
	OccurredAt time.Time       `json:"occurred_at"`
	ReceivedAt time.Time       `json:"received_at"`
}

type reviewActor struct {
	Login string `json:"login"`
	Type  string `json:"type"`
}

type reviewMessage struct {
	ID          int64       `json:"id"`
	Body        string      `json:"body"`
	User        reviewActor `json:"user"`
	CreatedAt   time.Time   `json:"created_at"`
	UpdatedAt   time.Time   `json:"updated_at"`
	SubmittedAt time.Time   `json:"submitted_at"`
}

type reviewEnvelope struct {
	Action     string          `json:"action"`
	Repository CheckRepository `json:"repository"`
	Sender     reviewActor     `json:"sender"`
	Issue      struct {
		Number      int64     `json:"number"`
		PullRequest *struct{} `json:"pull_request"`
	} `json:"issue"`
	PullRequest struct {
		Number int64 `json:"number"`
	} `json:"pull_request"`
	Comment reviewMessage `json:"comment"`
	Review  reviewMessage `json:"review"`
}

// DecodeReviewActivity recognizes explicit evidence. Editing an old command
// must not manufacture a new request. Unrelated comments are ignored.
func DecodeReviewActivity(eventType string, data []byte) (ReviewActivity, bool, error) {
	var e reviewEnvelope
	if err := json.Unmarshal(data, &e); err != nil {
		return ReviewActivity{}, false, errors.New("invalid review event JSON")
	}
	a := ReviewActivity{Repository: e.Repository, EventType: eventType}
	var m reviewMessage
	switch eventType {
	case "issue_comment":
		if e.Issue.PullRequest == nil || (e.Action != "created" && e.Action != "edited") {
			return a, false, nil
		}
		a.PR, m = e.Issue.Number, e.Comment
		a.OccurredAt = m.CreatedAt
		if e.Action == "edited" {
			a.OccurredAt = m.UpdatedAt
		}
	case "pull_request_review":
		if e.Action != "submitted" {
			return a, false, nil
		}
		a.PR, m = e.PullRequest.Number, e.Review
		a.OccurredAt = m.SubmittedAt
	default:
		return a, false, nil
	}
	a.Actor, a.SourceID = m.User.Login, m.ID
	body := strings.TrimSpace(m.Body)
	if m.User.Type == "User" && e.Sender.Type == "User" && e.Sender.Login == m.User.Login && eventType == "issue_comment" && e.Action == "created" {
		switch body {
		case "@coderabbitai full review":
			a.Provider, a.Mode, a.Kind = "CodeRabbit", "full", "requested"
		case "@coderabbitai review":
			a.Provider, a.Mode, a.Kind = "CodeRabbit", "incremental", "requested"
		case "/review":
			// Shared commands are not proof of a specific provider.
			a.Provider, a.Mode, a.Kind = "Unclassified", "unspecified", "requested"
		case "/review -i":
			a.Provider, a.Mode, a.Kind = "Unclassified", "incremental", "requested"
		}
	} else if m.User.Type == "Bot" && e.Sender.Type == "Bot" && e.Sender.Login == m.User.Login {
		if m.User.Login == "coderabbitai[bot]" && strings.HasPrefix(body, "<!-- coderabbit-ai-generated:v1 -->") {
			a.Provider = "CodeRabbit"
			if eventType == "pull_request_review" {
				a.Kind = "review_published"
			} else if hasReviewMarker(m.Body, "<!-- This is an auto-generated comment: rate limited by coderabbit.ai -->") ||
				hasCodeRabbitRateLimitReply(m.Body) {
				a.Kind = "rate_limit_observed"
			} else if hasReviewMarker(m.Body, "<!-- This is an auto-generated comment: review in progress by coderabbit.ai -->") {
				a.Kind = "progress_observed"
			}
		} else if eventType == "issue_comment" {
			// Self-hosted installations may use different bot identities.
			// The marker is evidence, not authentication of a provider.
			switch {
			case body == "Preparing review...":
				// A generic progress phrase alone does not identify a provider.
				a.Provider, a.Kind = "Unclassified", "progress_observed"
			case body == "Failed to review PR":
				// The upstream failure phrase has no provider-specific marker.
				a.Provider, a.Kind = "Unclassified", "failure_reported"
			case body == "Failed to review PR\n\n<!-- pr-agent:review:failure -->":
				a.Provider, a.Kind = "PR-Agent", "failure_reported"
			case hasReviewMarker(m.Body, "<!-- pr-agent:review:full -->"):
				a.Provider, a.Kind, a.Mode = "PR-Agent", "review_published", "full"
			case hasReviewMarker(m.Body, "<!-- pr-agent:review:incremental -->"):
				a.Provider, a.Kind, a.Mode = "PR-Agent", "review_published", "incremental"
			}
		}
	}
	if a.Kind == "" {
		return a, false, nil
	}
	if a.Repository.ID <= 0 || a.PR <= 0 || a.SourceID <= 0 || a.OccurredAt.IsZero() || a.Actor == "" || a.Repository.FullName == "" {
		return ReviewActivity{}, false, errors.New("missing review activity identity or timestamp")
	}
	return a, true, nil
}

// Recognize the standalone envelope marker, independent of the configured heading.
// Require it before review content, rather than accepting a quoted example later.
func hasReviewMarker(body, marker string) bool {
	return reviewMarkerLine(strings.SplitN(body, "\n", reviewHeaderLines+1), marker) >= 0
}

const reviewHeaderLines = 10

func reviewMarkerLine(lines []string, marker string) int {
	for i, line := range lines[:min(reviewHeaderLines, len(lines))] {
		// Markdown indented code is example content, not a marker envelope.
		indent := 0
		for _, ch := range line {
			if ch == ' ' {
				indent++
			} else if ch == '\t' {
				indent += 4
			} else {
				break
			}
		}
		if indent >= 4 {
			continue
		}
		line = strings.TrimSpace(line)
		// A fenced example is review content, not an envelope.
		if strings.HasPrefix(line, "```") || strings.HasPrefix(line, "~~~") {
			return -1
		}
		if line == marker {
			return i
		}
	}
	return -1
}

func hasCodeRabbitRateLimitReply(body string) bool {
	const marker = "<!-- This is an auto-generated reply by CodeRabbit -->"
	lines := strings.SplitN(body, "\n", reviewHeaderLines+1)
	index := reviewMarkerLine(lines, marker)
	if index < 0 {
		return false
	}
	// Read the actual reply after the accepted marker, never an example
	// preceding it. Whitespace-only lines are not part of the reply.
	for _, line := range strings.Split(strings.Join(lines[index+1:], "\n"), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		return strings.HasPrefix(line, "Your included review limit is currently reached")
	}
	return false
}
