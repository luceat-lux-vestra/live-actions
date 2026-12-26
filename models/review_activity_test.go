package models

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestDecodeReviewActivity(t *testing.T) {
	for _, tc := range []struct {
		name, action, actor, actorType, body, kind, provider, mode string
	}{
		{"request", "created", "owner", "User", "/review -i", "requested", "Unclassified", "incremental"},
		{"shared full command", "created", "owner", "User", "/review", "requested", "Unclassified", "unspecified"},
		{"provider-specific command", "created", "owner", "User", "@coderabbitai full review", "requested", "CodeRabbit", "full"},
		{"ordinary mention", "created", "owner", "User", "Use @coderabbitai full review later", "", "", ""},
		{"quota", "created", "owner", "User", "@coderabbitai rate limit", "", "", ""},
		{"edited request", "edited", "owner", "User", "/review", "", "", ""},
		{"incremental result", "created", "custom[bot]", "Bot", "## Incremental PR Reviewer Guide 🔍\n\n<!-- pr-agent:review:incremental -->\n\nNo major issues detected", "review_published", "PR-Agent", "incremental"},
		{"incremental heading without marker", "created", "custom[bot]", "Bot", "## Incremental PR Reviewer Guide", "", "", ""},
		{"custom full heading", "created", "custom[bot]", "Bot", "## Custom review\n\n<!-- pr-agent:review:full -->", "review_published", "PR-Agent", "full"},
		{"custom incremental heading", "edited", "custom[bot]", "Bot", "## Custom review\n\n<!-- pr-agent:review:incremental -->", "review_published", "PR-Agent", "incremental"},
		{"extended heading", "created", "custom[bot]", "Bot", "## Review\n\nBadge\n\n<!-- pr-agent:review:incremental -->", "review_published", "PR-Agent", "incremental"},
		{"indented example", "created", "custom[bot]", "Bot", "Example:\n\n    <!-- pr-agent:review:full -->", "", "", ""},
		{"leading indented marker", "created", "custom[bot]", "Bot", "    <!-- pr-agent:review:full -->", "", "", ""},
		{"tab example", "created", "custom[bot]", "Bot", "Example:\n\t<!-- pr-agent:review:incremental -->", "", "", ""},
		{"fenced example", "created", "custom[bot]", "Bot", "## Example\n```html\n<!-- pr-agent:review:full -->\n```", "", "", ""},
		{"persistent", "edited", "custom[bot]", "Bot", "## PR Reviewer Guide\n\n<!-- pr-agent:review:full -->", "review_published", "PR-Agent", "full"},
		{"unmarked failure", "created", "custom[bot]", "Bot", "Failed to review PR", "failure_reported", "Unclassified", ""},
		{"human unmarked failure", "created", "owner", "User", "Failed to review PR", "", "", ""},
		{"failure", "created", "custom[bot]", "Bot", "Failed to review PR\n\n<!-- pr-agent:review:failure -->", "failure_reported", "PR-Agent", ""},
		{"spoofed human", "created", "owner", "User", "## PR Reviewer Guide\n\n<!-- pr-agent:review:full -->", "", "", ""},
		{"bot request", "created", "custom[bot]", "Bot", "/review", "", "", ""},
		{"generic preparation", "created", "custom[bot]", "Bot", "Preparing review...", "progress_observed", "Unclassified", ""},
		{"rate limited summary", "edited", "coderabbitai[bot]", "Bot", "<!-- coderabbit-ai-generated:v1 -->\n<!-- This is an auto-generated comment: rate limited by coderabbit.ai -->", "rate_limit_observed", "CodeRabbit", ""},
		{"rate limited reply", "created", "coderabbitai[bot]", "Bot", "<!-- coderabbit-ai-generated:v1 -->\n<!-- This is an auto-generated reply by CodeRabbit -->\nYour included review limit is currently reached", "rate_limit_observed", "CodeRabbit", ""},
		{"indented quota example before real reply", "created", "coderabbitai[bot]", "Bot", "<!-- coderabbit-ai-generated:v1 -->\n    <!-- This is an auto-generated reply by CodeRabbit -->\nYour included review limit is currently reached\n<!-- This is an auto-generated reply by CodeRabbit -->\nUnrelated reply", "", "CodeRabbit", ""},
		{"blank quota reply", "created", "coderabbitai[bot]", "Bot", "<!-- coderabbit-ai-generated:v1 -->\n<!-- This is an auto-generated reply by CodeRabbit -->\n  \nYour included review limit is currently reached", "rate_limit_observed", "CodeRabbit", ""},
		{"quota reply", "created", "coderabbitai[bot]", "Bot", "<!-- coderabbit-ai-generated:v1 -->\n<!-- This is an auto-generated reply by CodeRabbit -->\nMore reviews will be available in 25 minutes.", "", "CodeRabbit", ""},
		{"quoted status", "created", "coderabbitai[bot]", "Bot", "<!-- coderabbit-ai-generated:v1 -->\n> <!-- This is an auto-generated comment: rate limited by coderabbit.ai -->", "", "CodeRabbit", ""},
		{"fenced status", "created", "coderabbitai[bot]", "Bot", "<!-- coderabbit-ai-generated:v1 -->\n```html\n<!-- This is an auto-generated comment: review in progress by coderabbit.ai -->\n```", "", "CodeRabbit", ""},
		{"qodo progress", "created", "qodo-code-review[bot]", "Bot", "\n<h3>Qodo is busy working</h3>\n\nCheck back in a few minutes.", "progress_observed", "Qodo", ""},
		{"qodo publication", "edited", "qodo-code-review[bot]", "Bot", "<h3>Code Review by Qodo</h3>\n\n<code>Resolved findings</code>", "review_published", "Qodo", ""},
		{"qodo summary", "created", "qodo-code-review[bot]", "Bot", "<h3>PR Summary by Qodo</h3>", "", "", ""},
		{"qodo quoted header", "created", "qodo-code-review[bot]", "Bot", "> <h3>Code Review by Qodo</h3>", "", "", ""},
		{"wrong bot", "created", "another[bot]", "Bot", "<h3>Code Review by Qodo</h3>", "", "", ""},
		{"progress", "edited", "coderabbitai[bot]", "Bot", "<!-- coderabbit-ai-generated:v1 -->\n<!-- This is an auto-generated comment: review in progress by coderabbit.ai -->", "progress_observed", "CodeRabbit", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			user := map[string]string{"login": tc.actor, "type": tc.actorType}
			payload, err := json.Marshal(map[string]any{
				"action": tc.action, "sender": user,
				"repository": map[string]any{"id": 1, "full_name": "owner/repo"},
				"issue":      map[string]any{"number": 2, "pull_request": map[string]any{}},
				"comment":    map[string]any{"id": 3, "user": user, "body": tc.body, "created_at": "2026-12-12T00:00:00Z", "updated_at": "2026-12-12T00:01:00Z"},
			})
			if err != nil {
				t.Fatal(err)
			}
			a, recognized, err := DecodeReviewActivity("issue_comment", payload)
			if err != nil || recognized != (tc.kind != "") || a.Kind != tc.kind {
				t.Fatalf("got %+v recognized=%v err=%v", a, recognized, err)
			}
			if recognized && (a.Provider != tc.provider || a.Mode != tc.mode) {
				t.Fatalf("unexpected provider/mode classification: %+v", a)
			}
		})
	}
}

func TestDecodeSubmittedReview(t *testing.T) {
	payload := []byte(`{"action":"submitted","sender":{"login":"coderabbitai[bot]","type":"Bot"},"repository":{"id":1,"full_name":"owner/repo"},"pull_request":{"number":2},"review":{"id":3,"user":{"login":"coderabbitai[bot]","type":"Bot"},"body":"<!-- coderabbit-ai-generated:v1 -->","submitted_at":"2026-12-12T00:00:00Z"}}`)
	a, recognized, err := DecodeReviewActivity("pull_request_review", payload)
	if err != nil || !recognized || a.Kind != "review_published" {
		t.Fatalf("got %+v recognized=%v err=%v", a, recognized, err)
	}
}

func TestReviewMarkerHeaderBoundary(t *testing.T) {
	const marker = "<!-- pr-agent:review:full -->"
	for _, tc := range []struct {
		body string
		want bool
	}{
		{"## Review\n" + strings.Repeat("\n", 8) + marker, true},
		{"## Review\n" + strings.Repeat("\n", 9) + marker, false},
		{"## Review\n> " + marker, false},
		{"## Review\ntext " + marker, false},
	} {
		if got := hasReviewMarker(tc.body, marker); got != tc.want {
			t.Errorf("hasReviewMarker(%q) = %v, want %v", tc.body, got, tc.want)
		}
	}
}
