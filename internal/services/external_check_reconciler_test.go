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
)

type externalCheckTestStore struct {
	candidates []database.ExternalCheckVerificationCandidate
	verified   []models.ExternalCheckVerification
}

func (s *externalCheckTestStore) ExternalCheckVerificationUpperID(context.Context) (int64, error) {
	var highest int64
	for _, c := range s.candidates {
		highest = max(highest, c.Revision)
	}
	return highest, nil
}
func (s *externalCheckTestStore) ListExternalCheckScheduledCandidates(_ context.Context, _, _ time.Time, after, upper int64, limit int, _ bool, policy database.ExternalCheckVerificationSchedule) ([]database.ExternalCheckVerificationCandidate, error) {
	var result []database.ExternalCheckVerificationCandidate
	if !policy.PrioritySince.IsZero() || policy.OnlyTerminalRefresh {
		return result, nil
	}
	for _, c := range s.candidates {
		if c.State.FirstObservationID > after && c.State.FirstObservationID <= upper {
			result = append(result, c)
			if len(result) == limit {
				break
			}
		}
	}
	return result, nil
}
func (s *externalCheckTestStore) StoreExternalCheckVerification(_ context.Context, c database.ExternalCheckVerificationCandidate, v models.ExternalCheckVerification) (bool, error) {
	if v.ObservationRevision != c.Revision {
		return false, fmt.Errorf("revision mismatch")
	}
	s.verified = append(s.verified, v)
	return true, nil
}

func externalCheckCandidateFixtures(n int) []database.ExternalCheckVerificationCandidate {
	var candidates []database.ExternalCheckVerificationCandidate
	for i := 1; i <= n; i++ {
		state := externalCheckStateFixture()
		state.FirstObservationID = int64(i * 3)
		state.Observation.ID = int64(i*3 + 1)
		state.ObservationRevision = int64(i*3 + 2)
		state.Observation.Event.CheckRun.ID = int64(i + 40)
		candidates = append(candidates, database.ExternalCheckVerificationCandidate{State: state, Revision: int64(i*3 + 2)})
	}
	return candidates
}

func TestExternalCheckSweepBoundsRedirectsAndResumesPartiallyCheckedIdentity(t *testing.T) {
	logger.InitLogger("error")
	r, err := NewRunReconciler(nil, "github.com", "mock-only-token", time.Minute, time.Hour, nil)
	if err != nil {
		t.Fatal(err)
	}
	store := &externalCheckTestStore{candidates: externalCheckCandidateFixtures(6)}
	calls := 0
	r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
		calls++
		return externalCheckRedirectSweepResponse(t, req, calls == 1)
	})
	r.sweepExternalChecks(context.Background())
	if calls != 0 {
		t.Fatal("external verification was not disabled by default")
	}
	if err := r.EnableExternalCheckVerification(store); err != nil {
		t.Fatal(err)
	}
	r.sweepExternalChecks(context.Background())
	if calls != 9 || len(store.verified) != 5 || r.external.cursor != 15 {
		t.Fatalf("first sweep calls=%d verified=%d cursor=%d", calls, len(store.verified), r.external.cursor)
	}
	r.sweepExternalChecks(context.Background())
	if calls != 12 || len(store.verified) != 6 || r.external.cursor != 0 || r.external.upperID != 0 {
		t.Fatalf("second sweep calls=%d verified=%d cursor=%d upper=%d", calls, len(store.verified), r.external.cursor, r.external.upperID)
	}
	for i, verified := range store.verified {
		if verified.CheckRunID != int64(41+i) {
			t.Fatalf("skipped or duplicated identity: %+v", verified)
		}
	}
}

func externalCheckRedirectSweepResponse(t *testing.T, req *http.Request, first bool) (*http.Response, error) {
	t.Helper()
	if req.Method != http.MethodGet || req.URL.Host != "api.github.com" {
		t.Fatal("unexpected nonread or foreign request")
	}
	header := make(http.Header)
	code := http.StatusOK
	body := ""
	switch {
	case first:
		code = http.StatusFound
		header.Set("Location", "https://api.github.com/repos/owner/repo?redirected=1")
	case req.URL.Path == "/repos/owner/repo":
		body = `{"id":9,"full_name":"owner/repo"}`
	case strings.HasPrefix(req.URL.Path, "/repos/owner/repo/check-runs/"):
		id, _ := strconv.ParseInt(strings.TrimPrefix(req.URL.Path, "/repos/owner/repo/check-runs/"), 10, 64)
		body = fmt.Sprintf(`{"url":"https://api.github.com/repos/owner/repo/check-runs/%d","id":%d,"app":{"id":12},"head_sha":%q,"status":"in_progress"}`, id, id, externalCheckTestHead)
	case strings.HasPrefix(req.URL.Path, "/repos/owner/repo/commits/"):
		body = fmt.Sprintf(`[{"number":1,"state":"open","base":{"repo":{"id":9}},"head":{"sha":%q}}]`, externalCheckTestHead)
	default:
		t.Fatalf("unexpected path: %s", req.URL.Path)
	}
	return &http.Response{StatusCode: code, Header: header, Body: io.NopCloser(strings.NewReader(body))}, nil
}

func TestExternalCheckSweepSharesRateLimitAndCoolsOnlyFailedRevision(t *testing.T) {
	logger.InitLogger("error")
	for _, code := range []int{http.StatusForbidden, http.StatusTooManyRequests} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			r, err := NewRunReconciler(nil, "github.com", "mock-only-token", time.Minute, time.Hour, nil)
			if err != nil {
				t.Fatal(err)
			}
			store := &externalCheckTestStore{candidates: externalCheckCandidateFixtures(1)}
			if err := r.EnableExternalCheckVerification(store); err != nil {
				t.Fatal(err)
			}
			calls := 0
			r.client.Transport = externalCheckMockTransport(func(_ *http.Request) (*http.Response, error) {
				calls++
				return &http.Response{StatusCode: code, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}, nil
			})
			r.sweepExternalChecks(context.Background())
			r.sweepExternalChecks(context.Background())
			if calls != 1 || len(store.verified) != 0 {
				t.Fatalf("unexpected retries/evidence calls=%d verified=%d", calls, len(store.verified))
			}
			if code == http.StatusTooManyRequests {
				if r.retryAt.IsZero() || r.external.cursor != 0 {
					t.Fatal("shared rate limit must hold the cursor")
				}
			} else {
				if !r.retryAt.IsZero() {
					t.Fatal("permission failure incorrectly caused shared backoff")
				}
				store.candidates[0].Revision++
				store.candidates[0].State.ObservationRevision++
				r.sweepExternalChecks(context.Background())
				if calls != 2 {
					t.Fatal("new observation revision did not invalidate failed lookup cooldown")
				}
			}
		})
	}
}

// Exercise the actual shared-scheduler entry and real SQLite migration/store
// with mocked REST transport. No live credentials or listening socket.
func TestExternalCheckSweepPersistsSeparateEvidenceThroughActualScheduler(t *testing.T) {
	logger.InitLogger("error")
	w, read, err := database.InitDB(filepath.Join(t.TempDir(), "verification.db"))
	if err != nil {
		t.Fatal(err)
	}
	db := database.NewDBWrapper(w, read)
	t.Cleanup(func() { db.StopExternalQueries(); _ = read.Close(); _ = w.Close() })
	ctx := context.Background()
	state := externalCheckStateFixture()
	event := state.Observation.Event
	event.CheckRun.Name = "external check"
	oldStart := time.Now().UTC().Add(-3 * time.Hour)
	event.CheckRun.StartedAt = &oldStart
	// Retain contradictory fixture evidence for the dashboard, but do not
	// use it as an API candidate or repeatedly cool down its revision.
	contradictory := event
	contradictory.CheckRun.ID = 41
	contradictory.CheckRun.Conclusion = "neutral"
	if inserted, err := db.StoreCheckRunObservation(ctx, contradictory, "mock-contradictory", oldStart); err != nil || !inserted {
		t.Fatalf("seed contradictory observation: %v", err)
	}
	if inserted, err := db.StoreCheckRunObservation(ctx, event, "mock-delivery", oldStart); err != nil || !inserted {
		t.Fatalf("seed observation: %v", err)
	}
	r, err := NewRunReconciler(db, "github.com", "mock-only-token", time.Minute, time.Hour, func(models.WorkflowUpdateEvent) {
		t.Fatal("external-only verification emitted native workflow event")
	})
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
		calls++
		var body string
		switch req.URL.Path {
		case "/repos/owner/repo":
			body = `{"id":9,"full_name":"owner/repo"}`
		case "/repos/owner/repo/check-runs/42":
			body = fmt.Sprintf(`{"url":"https://api.github.com/repos/owner/repo/check-runs/42","id":42,"head_sha":%q,"app":{"id":12},"status":"completed","conclusion":"failure","started_at":%q,"completed_at":%q}`, externalCheckTestHead, oldStart.Format(time.RFC3339Nano), oldStart.Add(time.Minute).Format(time.RFC3339Nano))
		default:
			t.Fatalf("unexpected request: %s", req.URL.Path)
		}
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	r.sweepAll(ctx)
	if calls != 0 {
		t.Fatal("default-off unexpectedly queried GitHub")
	}
	if err := r.EnableExternalCheckVerification(db); err != nil {
		t.Fatal(err)
	}
	r.sweepAll(ctx)
	assertExternalSchedulerEvidence(t, ctx, db, r, calls)
	r.sweepAll(ctx)
	if calls != 2 {
		t.Fatal("fresh verification should not be immediately fetched again")
	}
}

func assertExternalSchedulerEvidence(t *testing.T, ctx context.Context, db database.DatabaseInterface, r *RunReconciler, calls int) {
	t.Helper()
	verified, err := db.GetExternalCheckVerification(ctx, 9, 42)
	if err != nil || verified.Status != "completed" || verified.Conclusion != "failure" || calls != 2 {
		t.Fatalf("separate verification failed: %+v, calls=%d, err=%v", verified, calls, err)
	}
	if len(r.external.failedUntil) != 0 {
		t.Fatal("intrinsically contradictory observation reached the verification retry cache")
	}
	prior, err := db.GetCheckRunState(ctx, 9, 41)
	if err != nil || prior.Observation.Event.CheckRun.Conclusion != "neutral" {
		t.Fatalf("contradictory observation was altered: %+v, err=%v", prior, err)
	}
	observed, err := db.GetCheckRunState(ctx, 9, 42)
	if err != nil || observed.Observation.Event.CheckRun.Status != "in_progress" {
		t.Fatalf("webhook observation changed: %+v, err=%v", observed, err)
	}
	running, queued, err := db.GetCurrentJobCounts(ctx)
	if err != nil || running != 0 || queued != 0 {
		t.Fatal("native runner metrics changed")
	}
}
