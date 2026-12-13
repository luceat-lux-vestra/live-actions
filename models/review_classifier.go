package models

import (
	"bytes"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"

	"gopkg.in/yaml.v3"
)

//go:embed review_activity_rules.yaml
var bundledReviewRules []byte

const (
	maxReviewRulesBytes = 256 * 1024
	maxReviewRules = 256
	reviewHeaderLines = 10
)

// ReviewClassifier holds validated, immutable classification rules.
// Rules are evaluated in file order, with the first match winning.
// Provider names, actor identities and message formats are data, not code.
type ReviewClassifier struct {
	rules []reviewRule
}

type reviewRuleFile struct {
	Version int `yaml:"version"`
	Rules []reviewRule `yaml:"rules"`
}

type reviewRule struct {
	ID string `yaml:"id"`
	ActorType string `yaml:"actor_type"`
	Actors []string `yaml:"actors"`
	Event string `yaml:"event"`
	Actions []string `yaml:"actions"`
	ExactBody string `yaml:"exact_body"`
	Header string `yaml:"header"`
	Marker string `yaml:"marker"`
	ReplyPrefix string `yaml:"reply_prefix"`
	Provider string `yaml:"provider"`
	Kind string `yaml:"kind"`
	Mode string `yaml:"mode"`
}

var defaultReviewClassifier = sync.OnceValues(func() (*ReviewClassifier, error) {
	return ParseReviewClassifier(bundledReviewRules)
})

// LoadReviewClassifier loads a complete replacement rule file, or the bundled
// registry when no file is configured. Invalid configuration fails startup.
func LoadReviewClassifier(path string) (*ReviewClassifier, error) {
	if path == "" {
		return defaultReviewClassifier()
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open review rules: %w", err)
	}
	defer func() { _ = file.Close() }()
	data, err := io.ReadAll(io.LimitReader(file, maxReviewRulesBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read review rules: %w", err)
	}
	return ParseReviewClassifier(data)
}

func ParseReviewClassifier(data []byte) (*ReviewClassifier, error) {
	if len(data) > maxReviewRulesBytes {
		return nil, errors.New("review rules file exceeds size limit")
	}
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	var config reviewRuleFile
	if err := decoder.Decode(&config); err != nil {
		return nil, fmt.Errorf("invalid review rules: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return nil, errors.New("review rules must contain exactly one YAML document")
	}
	if config.Version != 1 || len(config.Rules) == 0 || len(config.Rules) > maxReviewRules {
		return nil, errors.New("unsupported review rules version or invalid rule count")
	}
	seen := make(map[string]bool)
	for i, r := range config.Rules {
		if err := r.validate(); err != nil {
			return nil, fmt.Errorf("review rule %d (%q): %w", i+1, r.ID, err)
		}
		if seen[r.ID] {
			return nil, fmt.Errorf("duplicate review rule ID %q", r.ID)
		}
		seen[r.ID] = true
	}
	return &ReviewClassifier{rules: config.Rules}, nil
}

func (r reviewRule) validate() error {
	if strings.TrimSpace(r.ID) == "" || strings.TrimSpace(r.Provider) == "" || len(r.Actions) == 0 {
		return errors.New("id, provider and actions are required")
	}
	if r.ActorType != "User" && r.ActorType != "Bot" {
		return errors.New("actor_type must be User or Bot")
	}
	for _, actor := range r.Actors {
		if actor == "" || strings.TrimSpace(actor) != actor {
			return errors.New("invalid actor selector")
		}
	}
	for _, action := range r.Actions {
		if (r.Event != "issue_comment" || (action != "created" && action != "edited")) &&
			(r.Event != "pull_request_review" || action != "submitted") {
			return errors.New("unsupported event/action")
		}
	}
	switch r.Kind {
	case "requested", "progress_observed", "review_published", "rate_limit_observed", "failure_reported":
	default:
		return errors.New("unsupported evidence kind")
	}
	switch r.Mode {
	case "", "full", "incremental", "unspecified":
	default:
		return errors.New("unsupported mode")
	}
	if r.Event == "pull_request_review" && (r.ActorType != "Bot" || r.Kind != "review_published" || r.Mode != "" || len(r.Actors) == 0 || r.ExactBody != "" || r.Header != "" || r.Marker != "" || r.ReplyPrefix != "") {
		return errors.New("submitted review rules may only alias specific bot actors")
	}
	if r.ActorType == "User" {
		if r.Kind != "requested" || r.Event != "issue_comment" || len(r.Actions) != 1 || r.Actions[0] != "created" || r.ExactBody == "" {
			return errors.New("user rules must match an exact newly created request")
		}
	} else if r.Kind == "requested" {
		return errors.New("bot observations cannot be request rules")
	}
	if strings.TrimSpace(r.ExactBody) != r.ExactBody {
		return errors.New("exact_body must not contain leading or trailing whitespace")
	}
	for _, line := range []string{r.Header, r.Marker, r.ReplyPrefix} {
		if strings.ContainsAny(line, "\r\n") || strings.TrimSpace(line) != line {
			return errors.New("header, marker and reply prefix must be single unindented lines")
		}
	}
	if isReviewFence(r.Marker) {
		return errors.New("marker must not start with a code fence")
	}
	if r.ReplyPrefix != "" && r.Marker == "" {
		return errors.New("reply_prefix requires a standalone marker")
	}
	if r.ExactBody == "" && r.Header == "" && r.Marker == "" &&
		(r.ActorType != "Bot" || r.Event != "pull_request_review" || r.Kind != "review_published") {
		return errors.New("unconditional matching is only allowed for submitted bot reviews")
	}
	return nil
}

func (c *ReviewClassifier) classify(a *ReviewActivity, action string, actor reviewActor, body string) {
	for _, r := range c.rules {
		if actor.Type != r.ActorType || a.EventType != r.Event || !slices.Contains(r.Actions, action) ||
			(len(r.Actors) != 0 && !slices.Contains(r.Actors, actor.Login)) || !r.matches(body) {
			continue
		}
		a.Provider, a.Kind, a.Mode = r.Provider, r.Kind, r.Mode
		if a.Provider == "$actor" {
			a.Provider = actor.Login
		}
		return
	}
}

func (r reviewRule) matches(body string) bool {
	if r.ExactBody != "" && strings.TrimSpace(body) != r.ExactBody {
		return false
	}
	if r.Header != "" && firstNonblankLine(body) != r.Header {
		return false
	}
	if r.Marker != "" {
		lines := strings.SplitN(body, "\n", reviewHeaderLines+1)
		index := reviewMarkerLine(lines, r.Marker)
		if index < 0 {
			return false
		}
		if r.ReplyPrefix != "" {
			return strings.HasPrefix(firstNonblankLine(strings.Join(lines[index+1:], "\n")), r.ReplyPrefix)
		}
	}
	return true
}

// First nonblank line, preserving indentation (an example is not a header).
func firstNonblankLine(body string) string {
	for {
		line, rest, more := strings.Cut(body, "\n")
		line = strings.TrimSuffix(line, "\r")
		if strings.TrimSpace(line) != "" || !more {
			return line
		}
		body = rest
	}
}

func hasReviewMarker(body, marker string) bool {
	return reviewMarkerLine(strings.SplitN(body, "\n", reviewHeaderLines+1), marker) >= 0
}

func reviewMarkerLine(lines []string, marker string) int {
	for i, line := range lines[:min(reviewHeaderLines, len(lines))] {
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
		if isReviewFence(line) {
			return -1
		}
		if line == marker {
			return i
		}
	}
	return -1
}

func isReviewFence(line string) bool {
	return strings.HasPrefix(line, "```") || strings.HasPrefix(line, "~~~")
}
