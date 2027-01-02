package services

import (
	"context"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/models"
)

type externalCheckMockTransport func(*http.Request) (*http.Response, error)

func (f externalCheckMockTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

const externalCheckTestHead = "0123456789abcdef0123456789abcdef01234567"

func externalCheckStateFixture() models.CheckRunState {
	received := time.Date(2026, 1, 2, 1, 0, 0, 0, time.UTC)
	started := received.Add(-time.Minute)
	return models.CheckRunState{
		FirstObservationID: 3, ObservationRevision: 6, LastReceivedAt: received,
		Observation: models.CheckRunObservation{ID: 5, ReceivedAt: received, Event: models.CheckRunEvent{
			Action: "created", Repository: models.CheckRepository{ID: 9, FullName: "owner/repo"},
			CheckRun: models.CheckRun{ID: 42, HeadSHA: externalCheckTestHead, Status: "in_progress", StartedAt: &started,
				App: &models.CheckApp{ID: 12, Slug: "review-app"}, DetailsURL: "https://provider.invalid/untrusted"},
		}},
	}
}

func TestExternalCheckVerificationIsSeparateEvidence(t *testing.T) {
	repo := `{"id":9,"full_name":"owner/repo"}`
	completed := `{"url":"https://api.github.com/repos/owner/repo/check-runs/42","id":42,"head_sha":"` + externalCheckTestHead + `","app":{"id":12},"status":"completed","conclusion":"failure","started_at":"2026-01-02T00:59:00Z","completed_at":"2026-01-02T01:02:00Z"}`
	active := `{"url":"https://api.github.com/repos/owner/repo/check-runs/42","id":42,"head_sha":"` + externalCheckTestHead + `","app":{"id":12},"status":"in_progress","conclusion":null,"completed_at":null}`
	for _, tc := range []struct {
		name, repoBody, checkBody       string
		statusCode, repoCode, wantCalls int
		wantStatus                      string
		wantError                       bool
	}{
		{"confirmed completed", repo, completed, 200, 200, 2, "completed", false},
		{"still active", repo, active, 200, 200, 2, "in_progress", false},
		{"wrong repository", `{"id":10,"full_name":"owner/repo"}`, completed, 200, 200, 1, "", true},
		{"invalid canonical repository", `{"id":9,"full_name":"../new"}`, completed, 200, 200, 1, "", true},
		{"missing repository", "", completed, 200, 404, 1, "", true},
		{"wrong repository link", repo, strings.Replace(completed, "/repos/owner/repo/", "/repos/other/repo/", 1), 200, 200, 2, "", true},
		{"wrong API origin", repo, strings.Replace(completed, "https://api.github.com/", "https://provider.invalid/", 1), 200, 200, 2, "", true},
		{"wrong check", repo, strings.Replace(completed, `"id":42`, `"id":43`, 1), 200, 200, 2, "", true},
		{"wrong app", repo, strings.Replace(completed, `"id":12`, `"id":13`, 1), 200, 200, 2, "", true},
		{"wrong SHA", repo, strings.Replace(completed, externalCheckTestHead, strings.Repeat("f", 40), 1), 200, 200, 2, "", true},
		{"missing check", repo, "", 404, 200, 2, "", true},
		{"forbidden", repo, "", 403, 200, 2, "", true},
		{"rate limit", repo, "", 429, 200, 2, "", true},
		{"invalid JSON", repo, "{", 200, 200, 2, "", true},
		{"trailing JSON", repo, completed + " {}", 200, 200, 2, "", true},
		{"oversize", repo, completed + strings.Repeat(" ", maxReconciliationResponseBytes), 200, 200, 2, "", true},
		{"unknown status", repo, strings.Replace(active, `"in_progress"`, `"mystery"`, 1), 200, 200, 2, "", true},
		{"missing conclusion", repo, strings.Replace(completed, `"failure"`, `null`, 1), 200, 200, 2, "", true},
		{"missing completion", repo, strings.Replace(completed, `"2026-01-02T01:02:00Z"`, `null`, 1), 200, 200, 2, "", true},
		{"out of order completion", repo, strings.Replace(completed, `"2026-01-02T01:02:00Z"`, `"2026-01-02T00:58:00Z"`, 1), 200, 200, 2, "", true},
		{"contradictory active", repo, strings.Replace(active, `"conclusion":null`, `"conclusion":"failure"`, 1), 200, 200, 2, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := externalCheckStateFixture()
			r, err := NewRunReconciler(nil, "github.com", "mock-only-token", time.Minute, time.Hour, func(models.WorkflowUpdateEvent) {
				t.Fatal("external API evidence must not emit native workflow events")
			})
			if err != nil {
				t.Fatal(err)
			}
			calls := 0
			r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
				calls++
				if req.Method != http.MethodGet || req.URL.Scheme != "https" || req.URL.Host != "api.github.com" || req.Header.Get("Authorization") != "Bearer mock-only-token" {
					t.Fatalf("unexpected request: %s %s", req.Method, req.URL)
				}
				var code int
				var body string
				switch req.URL.Path {
				case "/repos/owner/repo":
					code, body = tc.repoCode, tc.repoBody
				case "/repos/owner/repo/check-runs/42":
					code, body = tc.statusCode, tc.checkBody
				default:
					t.Fatalf("unrecognized path %s", req.URL.Path)
				}
				return &http.Response{StatusCode: code, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			verification, err := r.verifyExternalCheck(context.Background(), database.ExternalCheckVerificationCandidate{State: state, Revision: 6}, r.client)
			if (err != nil) != tc.wantError || calls != tc.wantCalls || verification.Status != tc.wantStatus {
				t.Fatalf("status=%q calls=%d err=%v", verification.Status, calls, err)
			}
			if !tc.wantError && (verification.RepositoryID != 9 || verification.CheckRunID != 42 || verification.AppID != 12 || verification.ObservationID != 5 || verification.ObservationRevision != 6 || verification.FirstObservation != 3 || !verification.LastReceivedAt.Equal(state.LastReceivedAt) || verification.VerifiedAt.IsZero()) {
				t.Fatalf("incorrect separate verification: %+v", verification)
			}
			if !tc.wantError && tc.wantStatus == "completed" && (verification.Conclusion != "failure" || verification.CompletedAt == nil || verification.StartedAt == nil) {
				t.Fatalf("missing authoritative completion evidence: %+v", verification)
			}
			if tc.wantError && !reflect.DeepEqual(verification, models.ExternalCheckVerification{}) {
				t.Fatalf("failed lookup returned partial evidence: %+v", verification)
			}
			if tc.statusCode == 403 && !r.retryAt.IsZero() {
				t.Fatal("repository denial was incorrectly treated as a shared rate limit")
			}
			if state.Observation.Event.CheckRun.Status != "in_progress" {
				t.Fatal("webhook observation was altered")
			}
			if tc.statusCode == 429 {
				if _, err := r.verifyExternalCheck(context.Background(), database.ExternalCheckVerificationCandidate{State: state, Revision: 6}, r.client); err == nil || calls != tc.wantCalls {
					t.Fatal("retry ignored shared rate-limit backoff")
				}
			}
		})
	}
}

func TestExternalCheckVerificationRejectsIneligibleEvidenceBeforeLookup(t *testing.T) {
	for _, mutate := range []func(*models.CheckRunState){
		func(s *models.CheckRunState) { s.OrderingUncertain = true },
		func(s *models.CheckRunState) { s.Observation.Event.CheckRun.App = nil },
		func(s *models.CheckRunState) { s.Observation.Event.Repository.FullName = "../repo" },
		func(s *models.CheckRunState) { s.Observation.Event.Repository.FullName = "https://provider.invalid" },
		func(s *models.CheckRunState) { s.Observation.Event.CheckRun.HeadSHA = "not-a-commit" },
		func(s *models.CheckRunState) { s.Observation.Event.CheckRun.Status = "completed" },
		func(s *models.CheckRunState) { s.LastReceivedAt = time.Time{} },
		func(s *models.CheckRunState) { zero := time.Time{}; s.Observation.Event.CheckRun.StartedAt = &zero },
		func(s *models.CheckRunState) { s.Observation.Event.CheckRun.Conclusion = "failure" },
		func(s *models.CheckRunState) {
			s.Observation.Event.CheckRun.App.Slug = "github-actions"
			s.Observation.Event.CheckRun.App.Owner = &struct {
				Login string `json:"login"`
			}{"github"}
		},
	} {
		state := externalCheckStateFixture()
		mutate(&state)
		r, err := NewRunReconciler(nil, "github.com", "mock-only-token", time.Minute, time.Hour, nil)
		if err != nil {
			t.Fatal(err)
		}
		r.client.Transport = externalCheckMockTransport(func(*http.Request) (*http.Response, error) {
			t.Fatal("ineligible observation reached network transport")
			return nil, nil
		})
		if _, err := r.verifyExternalCheck(context.Background(), database.ExternalCheckVerificationCandidate{State: state, Revision: 6}, r.client); err == nil {
			t.Fatal("accepted ineligible observation")
		}
	}
}

// The observed path may redirect after a repository rename or transfer.
// The response must retain its immutable repository ID, and the next
// request and response link must use the validated canonical path.
func TestExternalCheckVerificationFollowsCanonicalRepositoryIdentity(t *testing.T) {
	state := externalCheckStateFixture()
	r, err := NewRunReconciler(nil, "github.com", "mock-only-token", time.Minute, time.Hour, nil)
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
		calls++
		if req.URL.Host != "api.github.com" || req.Method != http.MethodGet {
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.Host)
		}
		header := make(http.Header)
		code := http.StatusOK
		var body string
		switch req.URL.Path {
		case "/repos/owner/repo":
			code = http.StatusMovedPermanently
			header.Set("Location", "https://api.github.com/repos/new-owner/new-repo")
		case "/repos/new-owner/new-repo":
			body = `{"id":9,"full_name":"new-owner/new-repo"}`
		case "/repos/new-owner/new-repo/check-runs/42":
			body = `{"url":"https://api.github.com/repos/new-owner/new-repo/check-runs/42","id":42,"head_sha":"` + externalCheckTestHead + `","app":{"id":12},"status":"in_progress"}`
		default:
			t.Fatalf("unexpected path %s", req.URL.Path)
		}
		return &http.Response{StatusCode: code, Header: header, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	verification, err := r.verifyExternalCheck(context.Background(), database.ExternalCheckVerificationCandidate{State: state, Revision: 6}, r.client)
	if err != nil || calls != 3 || verification.RepositoryID != 9 || verification.CheckRunID != 42 {
		t.Fatalf("canonical repository verification failed: calls=%d verification=%+v err=%v", calls, verification, err)
	}
	if state.Observation.Event.Repository.FullName != "owner/repo" {
		t.Fatal("webhook repository snapshot mutated")
	}
}

func TestExternalCheckVerificationSafeFailureDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		err         error
		kind, stage string
		status      int
	}{
		{&externalCheckFailure{kind: "lookup_failed", stage: "repository", cause: &reconciliationHTTPError{status: 403}}, "github_api_http_error", "repository", 403},
		{&externalCheckFailure{kind: "lookup_failed", stage: "check", cause: &reconciliationHTTPError{status: 404}}, "github_api_http_error", "check", 404},
		{&externalCheckFailure{kind: "lookup_failed", stage: "check", cause: errors.New("private transport details")}, "lookup_failed", "check", 0},
		{&externalCheckFailure{kind: "check_identity_mismatch", stage: "check"}, "check_identity_mismatch", "check", 0},
	} {
		kind, stage, status := externalCheckFailureKind(tc.err)
		if kind != tc.kind || stage != tc.stage || status != tc.status || strings.Contains(tc.err.Error(), "private transport") {
			t.Fatalf("unsafe or incorrect diagnostic fields: %s %s %d", kind, stage, status)
		}
	}
}
