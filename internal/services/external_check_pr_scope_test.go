package services

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestExternalPRScopeSnapshotLookupBoundary(t *testing.T) {
	tests := []struct {
		name, body, link, result string
		code                     int
		throttled                bool
	}{
		{"current", fmt.Sprintf(`[{"number":1,"state":"open","base":{"repo":{"id":9}},"head":{"sha":"%s"}}]`, externalCheckTestHead), "", "current_open_head", 200, false},
		{"closed", fmt.Sprintf(`[{"number":1,"state":"closed","merged_at":null,"base":{"repo":{"id":9}},"head":{"sha":"%s"}}]`, externalCheckTestHead), "", "obsolete", 200, false},
		{"merged PR introducing default branch commit", fmt.Sprintf(`[{"number":1,"state":"closed","merged_at":"2026-01-01T00:00:00Z","base":{"repo":{"id":9}},"head":{"sha":"%s"}}]`, externalCheckTestHead), "", "unassociated", 200, false},
		{"closed merge state omitted", fmt.Sprintf(`[{"number":1,"state":"closed","base":{"repo":{"id":9}},"head":{"sha":"%s"}}]`, externalCheckTestHead), "", "unknown", 200, false},
		{"malformed merge state", fmt.Sprintf(`[{"number":1,"state":"closed","merged_at":false,"base":{"repo":{"id":9}},"head":{"sha":"%s"}}]`, externalCheckTestHead), "", "unknown", 200, false},
		{"mixed open positive and omitted merge state", fmt.Sprintf(`[{"number":1,"state":"closed","base":{"repo":{"id":9}},"head":{"sha":"%s"}},{"number":2,"state":"open","base":{"repo":{"id":9}},"head":{"sha":"%s"}}]`, externalCheckTestHead, externalCheckTestHead), "", "current_open_head", 200, false},
		{"partial closed", fmt.Sprintf(`[{"number":1,"state":"closed","base":{"repo":{"id":9}},"head":{"sha":"%s"}}]`, externalCheckTestHead), "<https://api.github.com/example?page=2>; rel=\"next\"", "unknown", 200, false},
		{"no associated PR", "[]", "", "unassociated", 200, false},
		{"open head absent association", "[]", "", "current_open_head", 200, false},
		{"open page incomplete", fmt.Sprintf(`[{"number":1,"state":"closed","base":{"repo":{"id":9}},"head":{"sha":"%s"}}]`, externalCheckTestHead), "", "unknown", 200, false},
		{"wrong repository", fmt.Sprintf(`[{"number":1,"state":"open","base":{"repo":{"id":10}},"head":{"sha":"%s"}}]`, externalCheckTestHead), "", "unknown", 200, false},
		{"denied", "", "", "unknown", 403, false},
		{"throttled", "", "", "", 429, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			core, observedLogs := observer.New(zap.WarnLevel)
			oldLogger := logger.Logger
			logger.Logger = zap.New(core)
			t.Cleanup(func() { logger.Logger = oldLogger })
			r, err := NewRunReconciler(nil, "github.com", "mock-token", time.Minute, time.Hour, nil)
			require.NoError(t, err)
			state := externalCheckStateFixture()
			c := database.ExternalCheckVerificationCandidate{State: state, Revision: state.ObservationRevision}
			calls := 0
			client := *r.client
			client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
				require.Equal(t, http.MethodGet, req.Method)
				require.Equal(t, "api.github.com", req.URL.Host)
				calls++
				status := 200
				h := make(http.Header)
				var body string
				switch req.URL.Path {
				case "/repos/owner/repo":
					body = `{"id":9,"full_name":"owner/repo"}`
				case fmt.Sprintf("/repos/owner/repo/check-runs/%d", state.Observation.Event.CheckRun.ID):
					id := state.Observation.Event.CheckRun.ID
					body = fmt.Sprintf(`{"url":"https://api.github.com/repos/owner/repo/check-runs/%d","id":%d,"app":{"id":12},"head_sha":"%s","status":"in_progress"}`, id, id, externalCheckTestHead)
				case "/repos/owner/repo/commits/" + externalCheckTestHead + "/pulls":
					require.Equal(t, "10", req.URL.Query().Get("per_page"))
					body, status = tt.body, tt.code
					if tt.link != "" {
						h.Set("Link", tt.link)
					}
				case "/repos/owner/repo/pulls":
					require.Equal(t, "open", req.URL.Query().Get("state"))
					body = "[]"
					if tt.name == "open head absent association" {
						body = fmt.Sprintf(`[{"number":2,"state":"open","base":{"repo":{"id":9}},"head":{"sha":"%s"}}]`, externalCheckTestHead)
					}
					if tt.name == "open page incomplete" {
						h.Set("Link", "<https://api.github.com/example?page=2>; rel=\"next\"")
					}
				default:
					t.Fatal("unexpected endpoint")
				}
				return &http.Response{StatusCode: status, Header: h, Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			v, err := r.verifyExternalCheckSnapshot(context.Background(), c, &client, true)
			expectedCalls := 3
			if tt.name == "closed" || tt.name == "closed merge state omitted" || tt.name == "merged PR introducing default branch commit" || tt.name == "partial closed" || tt.name == "no associated PR" || tt.name == "open head absent association" || tt.name == "open page incomplete" {
				expectedCalls = 4
			}
			require.Equal(t, expectedCalls, calls)
			if tt.throttled {
				require.Error(t, err)
				require.Equal(t, models.ExternalCheckVerification{}, v)
				require.False(t, r.retryAt.IsZero())
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.result, v.PRScope)
			require.NoError(t, v.Validate())
			if tt.name == "closed" {
				require.True(t, v.PullRequests[0].MergeStateKnown)
				require.Nil(t, v.PullRequests[0].MergedAt)
			}
			if tt.name == "closed merge state omitted" {
				require.False(t, v.PullRequests[0].MergeStateKnown)
				require.Nil(t, v.PullRequests[0].MergedAt)
			}
			if tt.name == "merged PR introducing default branch commit" {
				require.True(t, v.PullRequests[0].MergeStateKnown)
				require.NotNil(t, v.PullRequests[0].MergedAt)
			}
			require.True(t, r.retryAt.IsZero())
			if tt.name == "denied" {
				entries := observedLogs.FilterMessage("External check PR scope unavailable").All()
				require.Len(t, entries, 1)
				require.Equal(t, map[string]interface{}{"repository_id": int64(9), "check_run_id": state.Observation.Event.CheckRun.ID, "stage": "pull_requests", "reason": "github_api_http_error", "http_status": int64(403)}, entries[0].ContextMap())
			}

		})
	}
}
