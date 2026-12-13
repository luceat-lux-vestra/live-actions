package models

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const customReviewRules = `version: 1
rules:
  - id: custom
    actor_type: Bot
    actors: ["example-review[bot]"]
    event: issue_comment
    actions: ["created"]
    header: "Review finished"
    provider: Example
    kind: review_published
`

func TestExternalReviewRulesReplaceBundledRules(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rules.yaml")
	if err := os.WriteFile(path, []byte(customReviewRules), 0600); err != nil {
		t.Fatal(err)
	}
	c, err := LoadReviewClassifier(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		actor, body, want string
	}{
		{"example-review[bot]", "Review finished", "Example"},
		{"example-review[bot]", "    Review finished", ""},
		{"another[bot]", "Review finished", ""},
		{"qodo-code-review[bot]", "<h3>Code Review by Qodo</h3>", ""},
	} {
		user := map[string]string{"login": tc.actor, "type": "Bot"}
		payload, err := json.Marshal(map[string]any{
			"action": "created", "sender": user,
			"repository": map[string]any{"id": 1, "full_name": "owner/repo"},
			"issue": map[string]any{"number": 2, "pull_request": map[string]any{}},
			"comment": map[string]any{"id": 3, "user": user, "body": tc.body, "created_at": "2026-12-12T00:00:00Z"},
		})
		if err != nil {
			t.Fatal(err)
		}
		a, recognized, err := c.Decode("issue_comment", payload)
		if err != nil || recognized != (tc.want != "") || a.Provider != tc.want {
			t.Fatalf("actor=%s got %+v recognized=%v err=%v", tc.actor, a, recognized, err)
		}
	}
}

func TestReviewRulesRejectInvalidConfiguration(t *testing.T) {
	for _, input := range []string{
		"",
		strings.Replace(customReviewRules, "version: 1", "version: 2", 1),
		customReviewRules + "\n---\nversion: 1\n",
		strings.Replace(customReviewRules, "header:", "unknown_field:", 1),
		strings.Replace(customReviewRules, "issue_comment", "push", 1),
		strings.Replace(customReviewRules, "review_published", "approved", 1),
		strings.Replace(customReviewRules, "    header: \"Review finished\"\n", "", 1),
		strings.Replace(customReviewRules, "actor_type: Bot", "actor_type: User", 1),
	} {
		if _, err := ParseReviewClassifier([]byte(input)); err == nil {
			t.Errorf("accepted invalid registry: %q", input)
		}
	}
	if _, err := LoadReviewClassifier(filepath.Join(t.TempDir(), "absent.yaml")); err == nil {
		t.Fatal("missing external rules must fail, not silently fall back")
	}
}

func TestSubmittedBotReviewsUseRegistryOrActor(t *testing.T) {
	for _, tc := range []struct{ actor, provider string }{
		{"heydeer[bot]", "HeyDeer"},
		{"greptile-apps[bot]", "Greptile"},
		{"cubic-dev-ai[bot]", "cubic"},
		{"qodo-code-review[bot]", "Qodo"},
		{"unknown-review[bot]", "unknown-review[bot]"},
	} {
		user := map[string]string{"login": tc.actor, "type": "Bot"}
		data, err := json.Marshal(map[string]any{
			"action": "submitted", "sender": user,
			"repository": map[string]any{"id": 1, "full_name": "owner/repo"},
			"pull_request": map[string]any{"number": 2},
			"review": map[string]any{"id": 3, "user": user, "body": "", "submitted_at": "2026-12-12T00:00:00Z"},
		})
		if err != nil {
			t.Fatal(err)
		}
		a, recognized, err := DecodeReviewActivity("pull_request_review", data)
		if err != nil || !recognized || a.Provider != tc.provider || a.Kind != "review_published" {
			t.Fatalf("got %+v recognized=%v err=%v", a, recognized, err)
		}
	}
}

func TestCustomRegistryCannotDisableStandardBotReviews(t *testing.T) {
	c, err := ParseReviewClassifier([]byte(customReviewRules))
	if err != nil {
		t.Fatal(err)
	}
	data := []byte(`{"action":"submitted","sender":{"login":"new-bot[bot]","type":"Bot"},"repository":{"id":1,"full_name":"owner/repo"},"pull_request":{"number":2},"review":{"id":3,"user":{"login":"new-bot[bot]","type":"Bot"},"submitted_at":"2026-12-12T00:00:00Z"}}`)
	a, recognized, err := c.Decode("pull_request_review", data)
	if err != nil || !recognized || a.Provider != "new-bot[bot]" || a.Kind != "review_published" {
		t.Fatalf("standard evidence lost: %+v recognized=%v err=%v", a, recognized, err)
	}
	invalid := strings.Replace(customReviewRules, "issue_comment", "pull_request_review", 1)
	invalid = strings.Replace(invalid, "created", "submitted", 1)
	if _, err := ParseReviewClassifier([]byte(invalid)); err == nil {
		t.Fatal("standard review aliases must not inspect comment text")
	}
}

func TestExactBodySelectorWhitespace(t *testing.T) {
	for _, selector := range []string{"/review ", " /review", " ", "\t/review", "/review\n"} {
		data, err := json.Marshal(selector)
		if err != nil {
			t.Fatal(err)
		}
		rules := strings.Replace(customReviewRules, `header: "Review finished"`, "exact_body: "+string(data), 1)
		if _, err := ParseReviewClassifier([]byte(rules)); err == nil || !strings.Contains(err.Error(), "exact_body") {
			t.Errorf("expected invalid exact_body for %q, got %v", selector, err)
		}
	}
	rules := strings.Replace(customReviewRules, `header: "Review finished"`, `exact_body: "/review"`, 1)
	c, err := ParseReviewClassifier([]byte(rules))
	if err != nil {
		t.Fatal(err)
	}
	if !c.rules[0].matches(" \t/review\n") || c.rules[0].matches("/review extra") {
		t.Fatal("canonical exact_body must match trimmed comments exactly")
	}
}

func TestMarkerSelectorRejectsCodeFences(t *testing.T) {
	for _, selector := range []string{"```", "```review", "~~~", "~~~review"} {
		data, err := json.Marshal(selector)
		if err != nil {
			t.Fatal(err)
		}
		rules := strings.Replace(customReviewRules, `header: "Review finished"`, "marker: "+string(data), 1)
		if _, err := ParseReviewClassifier([]byte(rules)); err == nil || !strings.Contains(err.Error(), "marker") {
			t.Errorf("expected invalid marker for %q, got %v", selector, err)
		}
	}
	rules := strings.Replace(customReviewRules, `header: "Review finished"`, `marker: "<!-- review -->"`, 1)
	c, err := ParseReviewClassifier([]byte(rules))
	if err != nil {
		t.Fatal(err)
	}
	if !c.rules[0].matches("<!-- review -->\nfinished") {
		t.Fatal("standalone marker must match")
	}
	for _, fence := range []string{"```", "~~~"} {
		if c.rules[0].matches(fence+"\n<!-- review -->\n"+fence) {
			t.Errorf("marker inside %q fence must not match", fence)
		}
	}
}
