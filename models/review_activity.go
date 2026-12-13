package models

import (
	"encoding/json"
	"errors"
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
	return (*ReviewClassifier)(nil).Decode(eventType, data)
}

// Decode normalizes GitHub's envelope independently of the configured rules.
func (c *ReviewClassifier) Decode(eventType string, data []byte) (ReviewActivity, bool, error) {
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
	// A signed webhook establishes the envelope, not the meaning of its body.
	if m.User.Login == "" || m.User.Login != e.Sender.Login || m.User.Type != e.Sender.Type {
		return a, false, nil
	}
	if c == nil {
		var err error
		c, err = defaultReviewClassifier()
		if err != nil {
			return a, false, err
		}
	}
	c.classify(&a, e.Action, m.User, m.Body)
	// A submitted bot review is standard GitHub evidence even when no
	// optional rule matches. The actor login is the fallback identity.
	if a.Kind == "" && eventType == "pull_request_review" && m.User.Type == "Bot" {
		a.Provider, a.Kind = m.User.Login, "review_published"
	}
	if a.Kind == "" {
		return a, false, nil
	}
	if a.Repository.ID <= 0 || a.PR <= 0 || a.SourceID <= 0 || a.OccurredAt.IsZero() || a.Actor == "" || a.Repository.FullName == "" {
		return ReviewActivity{}, false, errors.New("missing review activity identity or timestamp")
	}
	return a, true, nil
}

