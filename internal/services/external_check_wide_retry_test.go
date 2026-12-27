package services

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/stretchr/testify/require"
)

func TestExternalPriorityDeferredIdentityGetsFullHistoricalSlice(t *testing.T) {
	for _, wideCost := range []int{6, 10} {
		for _, invalidate := range []bool{false, true} {
			t.Run(fmt.Sprintf("cost=%d/invalidate=%t", wideCost, invalidate), func(t *testing.T) {
				logger.InitLogger("error")
				w, rd, err := database.InitDB(filepath.Join(t.TempDir(), "wide.db"))
				require.NoError(t, err)
				db := database.NewDBWrapper(w, rd)
				t.Cleanup(func() { db.StopExternalQueries(); _ = rd.Close(); _ = w.Close() })
				ctx := context.Background()
				now := time.Now().UTC().Truncate(time.Millisecond)
				old := now.Add(-3 * time.Hour)
				for _, id := range []int64{1, 2} {
					ev := externalCheckStateFixture().Observation.Event
					ev.CheckRun.ID = id
					ev.CheckRun.Name = "review"
					ev.CheckRun.StartedAt = &old
					inserted, err := db.StoreCheckRunObservation(ctx, ev, fmt.Sprintf("seed-%d", id), old)
					require.NoError(t, err)
					require.True(t, inserted)
				}
				upper, err := db.ExternalCheckVerificationUpperID(ctx)
				require.NoError(t, err)
				cs, err := db.ListExternalCheckVerificationCandidates(ctx, now, now, 0, upper, 10, true)
				require.NoError(t, err)
				require.Len(t, cs, 2)
				c := cs[0]
				ev := c.State.Observation.Event
				previous := models.ExternalCheckVerification{
					RepositoryID: ev.Repository.ID, CheckRunID: ev.CheckRun.ID, AppID: ev.CheckRun.App.ID, HeadSHA: ev.CheckRun.HeadSHA,
					FirstObservation: c.State.FirstObservationID, ObservationID: c.State.Observation.ID, ObservationRevision: c.Revision,
					LastReceivedAt: c.State.LastReceivedAt, VerifiedAt: now.Add(-2 * time.Hour), Status: "in_progress", StartedAt: &old,
					PRScope: "current_open_head", PRListComplete: true, PullRequests: []models.ExternalCheckPullRequest{{Number: 1, RepositoryID: 9, State: "open", HeadSHA: ev.CheckRun.HeadSHA}},
				}
				wrote, err := db.StoreExternalCheckVerification(ctx, c, previous)
				require.NoError(t, err)
				require.True(t, wrote)
				r, err := NewRunReconciler(nil, "github.com", "mock-only", 15*time.Minute, time.Hour, nil)
				require.NoError(t, err)
				require.NoError(t, r.EnableExternalCheckVerification(db))
				calls := 0
				r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
					calls++
					h := make(http.Header)
					body := ""
					switch {
					case req.URL.Path == "/repos/owner/repo":
						// Four dispatches (three valid redirects) for repository
						// validation plus one check and one PR request = six.
						step, _ := strconv.Atoi(req.URL.Query().Get("mock_step"))
						if step < 3 {
							u := *req.URL
							q := u.Query()
							q.Set("mock_step", strconv.Itoa(step+1))
							u.RawQuery = q.Encode()
							h.Set("Location", u.String())
							return &http.Response{StatusCode: 302, Header: h, Body: io.NopCloser(strings.NewReader(""))}, nil
						}
						body = `{"id":9,"full_name":"owner/repo"}`
					case req.URL.Path == "/repos/owner/repo/check-runs/1":
						if wideCost == 10 {
							step, _ := strconv.Atoi(req.URL.Query().Get("mock_step"))
							if step < 3 {
								u := *req.URL
								q := u.Query()
								q.Set("mock_step", strconv.Itoa(step+1))
								u.RawQuery = q.Encode()
								h.Set("Location", u.String())
								return &http.Response{StatusCode: 302, Header: h, Body: io.NopCloser(strings.NewReader(""))}, nil
							}
						}
						body = fmt.Sprintf(`{"url":"https://api.github.com/repos/owner/repo/check-runs/1","id":1,"app":{"id":12},"head_sha":"%s","status":"in_progress"}`, ev.CheckRun.HeadSHA)
					case req.URL.Path == "/repos/owner/repo/check-runs/2":
						body = fmt.Sprintf(`{"url":"https://api.github.com/repos/owner/repo/check-runs/2","id":2,"app":{"id":12},"head_sha":"%s","status":"completed","conclusion":"success","completed_at":"%s"}`, ev.CheckRun.HeadSHA, old.Add(time.Minute).Format(time.RFC3339Nano))
					case strings.HasPrefix(req.URL.Path, "/repos/owner/repo/commits/"):
						if wideCost == 10 && req.URL.Query().Get("mock_step") == "" {
							u := *req.URL
							q := u.Query()
							q.Set("mock_step", "1")
							u.RawQuery = q.Encode()
							h.Set("Location", u.String())
							return &http.Response{StatusCode: 302, Header: h, Body: io.NopCloser(strings.NewReader(""))}, nil
						}
						body = fmt.Sprintf(`[{"number":1,"state":"open","base":{"repo":{"id":9}},"head":{"sha":"%s"}}]`, ev.CheckRun.HeadSHA)
					default:
						t.Fatalf("unexpected path %s", req.URL.Path)
					}
					return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader(body))}, nil
				})
				r.sweepExternalChecks(ctx)
				require.Equal(t, 6, calls, "historical uses cached validated repository after priority cap")
				require.NotNil(t, r.external.priorityDeferred)
				require.Equal(t, c.Revision, r.external.priorityDeferred.revision)
				require.NotContains(t, r.external.failedUntil, c.Revision, "priority-only exhaustion is not a global failure")
				v, err := db.GetExternalCheckVerification(ctx, 9, 1)
				require.NoError(t, err)
				require.True(t, v.VerifiedAt.Equal(previous.VerifiedAt), "partial evidence must not replace prior snapshot")
				second, err := db.GetExternalCheckVerification(ctx, 9, 2)
				require.NoError(t, err)
				require.Equal(t, "completed", second.Status, "ordinary history must progress despite nested exhaustion")
				before := calls
				if invalidate {
					done := time.Now().UTC()
					ev.Action = "completed"
					ev.CheckRun.Status = "completed"
					ev.CheckRun.Conclusion = "success"
					ev.CheckRun.CompletedAt = &done
					inserted, err := db.StoreCheckRunObservation(ctx, ev, "terminal-new-revision", done)
					require.NoError(t, err)
					require.True(t, inserted)
					r.sweepExternalChecks(ctx)
					require.Equal(t, before, calls, "new terminal observation invalidates wide deferral before any HTTP call")
					require.Nil(t, r.external.priorityDeferred)
					_, err = db.GetExternalCheckVerification(ctx, 9, 1)
					require.Error(t, err)
					return
				}
				r.sweepExternalChecks(ctx)
				require.Equal(t, wideCost, calls-before, "feasible identity gets one full-width attempt without repeating priority cap")
				require.Nil(t, r.external.priorityDeferred)
				v, err = db.GetExternalCheckVerification(ctx, 9, 1)
				require.NoError(t, err)
				require.True(t, v.VerifiedAt.After(previous.VerifiedAt))
				require.Equal(t, "current_open_head", v.PRScope)
				require.Equal(t, "in_progress", v.Status)
			})
		}
	}
}
