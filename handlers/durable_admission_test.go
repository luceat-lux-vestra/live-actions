package handlers

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/config"
	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/models"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type admissionFixture struct {
	eventType, delivery, payload string
}

var admissionEvents = []admissionFixture{
	{"workflow_run", "fixture-run", `{"action":"completed","repository":{"name":"fixture","url":"https://example.invalid/fixture"},"workflow_run":{"id":123,"name":"CI","status":"completed","run_attempt":1,"display_title":"Build","conclusion":"success","created_at":"2026-12-11T11:50:00Z","run_started_at":"2026-12-11T11:51:00Z","updated_at":"2026-12-11T12:00:00Z"}}`},
	{"workflow_job", "fixture-job", `{"action":"completed","workflow_job":{"id":456,"name":"Build","status":"completed","run_id":123,"run_attempt":1,"labels":["fixture"],"conclusion":"success","created_at":"2026-12-11T11:51:00Z","started_at":"2026-12-11T11:52:00Z","completed_at":"2026-12-11T12:00:00Z"}}`},
	{"check_run", "fixture-check", checkRunCreatedPayload},
	{"status", "fixture-status", `{"id":41,"repository":{"id":12,"full_name":"owner/repo"},"sha":"0123456789012345678901234567890123456789","context":"ci/custom","state":"success","created_at":"2026-12-11T12:00:00Z"}`},
	{"workflow_run", "fixture-running-run", `{"action":"in_progress","repository":{"name":"fixture","url":"https://example.invalid/fixture"},"workflow_run":{"id":124,"name":"CI","status":"in_progress","run_attempt":2,"display_title":"Build","created_at":"2026-12-11T11:50:00Z","run_started_at":"2026-12-11T11:51:00Z","updated_at":"2026-12-11T11:52:00Z"}}`},
	{"workflow_job", "fixture-queued-job", `{"action":"queued","workflow_job":{"id":457,"name":"Build","status":"queued","run_id":124,"run_attempt":2,"labels":["fixture"],"created_at":"2026-12-11T11:53:00Z"}}`},
}

func sendAdmission(router *gin.Engine, cfg *config.Config, event admissionFixture, ctx context.Context) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(event.payload)).WithContext(ctx)
	req.Header.Set(GitHubSignatureHeader, signPayload(cfg.Vars.WebhookSecret, []byte(event.payload)))
	req.Header.Set(GitHubEventHeader, event.eventType)
	req.Header.Set(GitHubDeliveryHeader, event.delivery)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	return w
}

// TestAdmissionProcessFixture is run in an isolated subprocess. The real
// signed handler and production SQLite driver run with the worker deliberately
// not started, simulating a process interrupted between the ACK and replay.
// The second arm commits actual domain effects before abrupt exit but leaves
// the pending receipt unmodified, proving at-least-once state idempotency.
func TestAdmissionProcessFixture(t *testing.T) {
	path := os.Getenv("LIVE_ACTIONS_ADMISSION_TEST_DB")
	if path == "" {
		return
	}
	router, cfg := setupWebhookTest()
	w, r, err := database.InitDB(path)
	require.NoError(t, err)
	db := database.NewDBWrapper(w, r)
	h := newWebhookHandler(cfg, db, nil, nil)
	router.POST("/webhook", ValidateGitHubWebhook(cfg), h.Handle())
	for _, event := range admissionEvents {
		res := sendAdmission(router, cfg, event, context.Background())
		require.Equal(t, http.StatusAccepted, res.Code, res.Body.String())
		require.Contains(t, res.Body.String(), `"status":"persisted"`)
	}
	if os.Getenv("LIVE_ACTIONS_ADMISSION_TEST_APPLY") == "1" {
		events, err := db.GetPendingEventsGrouped(context.Background(), 10)
		require.NoError(t, err)
		require.Len(t, events, len(admissionEvents))
		for _, event := range events {
			require.NoError(t, h.handlers[event.EventType].HandleEvent(event.RawPayload, &event.Sequence))
		}
		_, err = w.Exec("UPDATE workflow_jobs SET updated_at='2001-01-01T00:00:00Z' WHERE id=457")
		require.NoError(t, err)
	}
	// No graceful stop, payload cleanup, or connection close.
	os.Exit(23)
}

func TestDurableAdmissionSurvivesProcessExitAndReplay(t *testing.T) {
	for _, mode := range []string{"0", "1"} {
		t.Run("effects-before-exit="+mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "admission.db")
			cmd := exec.Command(os.Args[0], "-test.run=^TestAdmissionProcessFixture$")
			cmd.Env = append(os.Environ(), "LIVE_ACTIONS_ADMISSION_TEST_DB="+path, "LIVE_ACTIONS_ADMISSION_TEST_APPLY="+mode)
			output, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			require.True(t, errors.As(err, &exit), string(output))
			require.Equal(t, 23, exit.ExitCode(), string(output))

			router, cfg := setupWebhookTest()
			w, r, err := database.InitDB(path)
			require.NoError(t, err)
			defer w.Close()
			defer r.Close()
			db := database.NewDBWrapper(w, r)
			h := newWebhookHandler(cfg, db, nil, nil)
			defer h.Shutdown()
			router.POST("/webhook", ValidateGitHubWebhook(cfg), h.Handle())
			for _, event := range admissionEvents {
				var initial string
				require.NoError(t, r.QueryRow("SELECT received_at FROM webhook_admission_receipts WHERE delivery_id=? AND outcome='pending'", event.delivery).Scan(&initial))
				res := sendAdmission(router, cfg, event, context.Background())
				require.Equal(t, http.StatusAccepted, res.Code, res.Body.String())
				var same string
				require.NoError(t, r.QueryRow("SELECT received_at FROM webhook_admission_receipts WHERE delivery_id=?", event.delivery).Scan(&same))
				require.Equal(t, initial, same)
				changed := event
				changed.payload += " " // valid, but not the original request bytes
				require.Equal(t, http.StatusConflict, sendAdmission(router, cfg, changed, context.Background()).Code)
			}

			h.orderingService.Start()
			require.Eventually(t, func() bool {
				var count int
				e := r.QueryRow("SELECT COUNT(*) FROM webhook_admission_receipts WHERE outcome='processed'").Scan(&count)
				return e == nil && count == len(admissionEvents)
			}, 5*time.Second, 20*time.Millisecond)
			for _, event := range admissionEvents {
				require.Equal(t, http.StatusOK, sendAdmission(router, cfg, event, context.Background()).Code)
			}
			// Native lifecycle fields remain equivalent and immutable check/status
			// observations are not duplicated. Local update timestamps and
			// view notifications are not exactly-once effects.
			for _, query := range []string{
				"SELECT COUNT(*) FROM workflow_runs WHERE id=123 AND status='completed' AND conclusion='success'",
				"SELECT COUNT(*) FROM workflow_jobs WHERE id=456 AND status='completed' AND conclusion='success'",
				"SELECT COUNT(*) FROM workflow_runs WHERE id=124 AND run_attempt=2 AND status='in_progress'",
				"SELECT COUNT(*) FROM workflow_jobs WHERE id=457 AND run_id=124 AND run_attempt=2 AND status='queued'",
				"SELECT COUNT(*) FROM check_run_observations WHERE delivery_id='fixture-check'",
				"SELECT COUNT(*) FROM commit_status_observations WHERE delivery_id='fixture-status'",
			} {
				var count int
				require.NoError(t, r.QueryRow(query).Scan(&count))
				require.Equal(t, 1, count, query)
			}
			var remaining int
			require.NoError(t, r.QueryRow("SELECT COUNT(*) FROM webhook_events WHERE raw_payload IS NOT NULL").Scan(&remaining))
			require.Zero(t, remaining)
			if mode == "1" {
				var clock string
				require.NoError(t, r.QueryRow("SELECT updated_at FROM workflow_jobs WHERE id=457").Scan(&clock))
				require.Equal(t, "2001-01-01T00:00:00Z", clock, "same admitted GUID must not advance original native observation clock")
				var effects int
				require.NoError(t, r.QueryRow("SELECT COUNT(*) FROM webhook_admission_receipts WHERE native_effect_committed=1").Scan(&effects))
				require.Equal(t, 4, effects)
				// A genuinely new delivery retains the original native
				// repeated nonterminal update policy.
				newDelivery := admissionEvents[5]
				newDelivery.delivery = "fixture-queued-new"
				require.Equal(t, http.StatusAccepted, sendAdmission(router, cfg, newDelivery, context.Background()).Code)
				require.Eventually(t, func() bool {
					var state string
					return r.QueryRow("SELECT outcome FROM webhook_admission_receipts WHERE delivery_id=?", newDelivery.delivery).Scan(&state) == nil && state == "processed"
				}, 3*time.Second, 20*time.Millisecond)
				require.NoError(t, r.QueryRow("SELECT updated_at FROM workflow_jobs WHERE id=457").Scan(&clock))
				require.NotEqual(t, "2001-01-01T00:00:00Z", clock)
			}
		})
	}
}

func TestDurableAdmissionFailureAndClosedGate(t *testing.T) {
	router, cfg := setupWebhookTest()
	w, r, err := database.InitDB(filepath.Join(t.TempDir(), "failure.db"))
	require.NoError(t, err)
	defer w.Close()
	defer r.Close()
	h := newWebhookHandler(cfg, database.NewDBWrapper(w, r), nil, nil)
	defer h.Shutdown()
	router.POST("/webhook", ValidateGitHubWebhook(cfg), h.Handle())
	event := admissionEvents[2]

	// Receipt insertion failure rolls back the pending insert atomically.
	_, err = w.Exec(`CREATE TRIGGER fail_admission BEFORE INSERT ON webhook_admission_receipts BEGIN SELECT RAISE(ABORT, 'fixture failure'); END`)
	require.NoError(t, err)
	require.Equal(t, http.StatusServiceUnavailable, sendAdmission(router, cfg, event, context.Background()).Code)
	for _, table := range []string{"webhook_events", "webhook_admission_receipts"} {
		var n int
		require.NoError(t, r.QueryRow("SELECT COUNT(*) FROM "+table).Scan(&n))
		require.Zero(t, n)
	}
	_, err = w.Exec("DROP TRIGGER fail_admission")
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.Equal(t, http.StatusServiceUnavailable, sendAdmission(router, cfg, event, ctx).Code)
	require.Equal(t, http.StatusAccepted, sendAdmission(router, cfg, event, context.Background()).Code)

	// A pending receipt without its payload is not a valid duplicate ACK.
	_, err = w.Exec("UPDATE webhook_events SET raw_payload=NULL WHERE delivery_id=?", event.delivery)
	require.NoError(t, err)
	require.Equal(t, http.StatusServiceUnavailable, sendAdmission(router, cfg, event, context.Background()).Code)
	_, err = w.Exec("UPDATE webhook_events SET raw_payload=? WHERE delivery_id=?", event.payload, event.delivery)
	require.NoError(t, err)
	require.NoError(t, h.db.MarkEventFailed(context.Background(), event.delivery, database.WebhookFailurePermanent))
	require.Equal(t, http.StatusUnprocessableEntity, sendAdmission(router, cfg, event, context.Background()).Code)

	h.CloseAdmission()
	require.Equal(t, http.StatusServiceUnavailable, sendAdmission(router, cfg, admissionEvents[0], context.Background()).Code)
	var received string
	require.ErrorIs(t, r.QueryRow("SELECT received_at FROM webhook_admission_receipts WHERE delivery_id=?", admissionEvents[0].delivery).Scan(&received), sql.ErrNoRows)
}

func TestDurableAdmissionShutdownWaitsForInFlightCommit(t *testing.T) {
	router, cfg := setupWebhookTest()
	w, r, err := database.InitDB(filepath.Join(t.TempDir(), "drain.db"))
	require.NoError(t, err)
	defer w.Close()
	defer r.Close()
	h := NewWebhookHandler(cfg, database.NewDBWrapper(w, r))
	defer h.Shutdown()
	router.POST("/webhook", ValidateGitHubWebhook(cfg), h.Handle())
	tx, err := w.Begin()
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()

	first := make(chan int, 1)
	go func() {
		first <- sendAdmission(router, cfg, admissionEvents[2], context.Background()).Code
	}()
	require.Eventually(t, func() bool { return h.orderingService.IngestQueueLen() == 1 }, time.Second, time.Millisecond)
	h.CloseAdmission()
	done := make(chan struct{})
	go func() { h.Shutdown(); close(done) }()
	require.Equal(t, http.StatusServiceUnavailable, sendAdmission(router, cfg, admissionEvents[0], context.Background()).Code)
	select {
	case <-done:
		t.Fatal("worker stopped before the in-flight admission resolved")
	case <-time.After(25 * time.Millisecond):
	}
	require.NoError(t, tx.Rollback())
	require.Equal(t, http.StatusAccepted, <-first)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("graceful worker shutdown did not complete")
	}
	var outcome string
	require.NoError(t, r.QueryRow("SELECT outcome FROM webhook_admission_receipts WHERE delivery_id=?", admissionEvents[2].delivery).Scan(&outcome))
	require.Contains(t, []string{"pending", "processed"}, outcome)
}

// Bounded synthetic ingress timing in-process; no network or real traffic.
// A few concurrent signed fixture senders exercise the actual handler,
// writer contention and worker wakeups. This is not an Android benchmark.
func TestAdmissionLocalBurst(t *testing.T) {
	router, cfg := setupWebhookTest()
	w, r, err := database.InitDB(filepath.Join(t.TempDir(), "burst.db"))
	require.NoError(t, err)
	defer w.Close()
	defer r.Close()
	h := NewWebhookHandler(cfg, database.NewDBWrapper(w, r))
	defer h.Shutdown()
	router.POST("/webhook", ValidateGitHubWebhook(cfg), h.Handle())
	const count = 466
	results := make(chan time.Duration, count)
	jobs := make(chan int, count)
	for i := range count {
		jobs <- i
	}
	close(jobs)
	var wg sync.WaitGroup
	start := time.Now()
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				event := admissionEvents[3]
				event.delivery = fmt.Sprintf("burst-fixture-%d", i)
				requestStart := time.Now()
				res := sendAdmission(router, cfg, event, context.Background())
				if res.Code != http.StatusAccepted {
					t.Errorf("fixture %d admission: %d", i, res.Code)
					continue
				}
				results <- time.Since(requestStart)
			}
		}()
	}
	wg.Wait()
	close(results)
	wall := time.Since(start)
	times := make([]time.Duration, 0, count)
	for d := range results {
		times = append(times, d)
	}
	require.Len(t, times, count)
	sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
	t.Logf("local fixture: n=%d concurrent=8 wall=%v p50=%v p95=%v p99=%v", count, wall, times[(count-1)*50/100], times[(count-1)*95/100], times[(count-1)*99/100])
	require.Eventually(t, func() bool {
		var n int
		return r.QueryRow("SELECT COUNT(*) FROM webhook_admission_receipts WHERE outcome='processed'").Scan(&n) == nil && n == count
	}, 15*time.Second, 20*time.Millisecond)
	t.Logf("all fixture receipts processed in %v", time.Since(start))
}

// A cancelled replay passes the worker's deadline to the actual native
// handlers' DB operations. An occupied writer pool must not indefinitely
// delay shutdown, and no uncommitted domain effect may finalize a receipt.
func TestDurableAdmissionReplayCancellationPreservesPending(t *testing.T) {
	router, cfg := setupWebhookTest()
	w, r, err := database.InitDB(filepath.Join(t.TempDir(), "replay-deadline.db"))
	require.NoError(t, err)
	defer w.Close()
	defer r.Close()
	db := database.NewDBWrapper(w, r)
	h := newWebhookHandler(cfg, db, nil, nil)
	defer h.Shutdown()
	router.POST("/webhook", ValidateGitHubWebhook(cfg), h.Handle())
	for _, event := range admissionEvents {
		require.Equal(t, http.StatusAccepted, sendAdmission(router, cfg, event, context.Background()).Code)
	}
	pending, err := db.GetPendingEventsGrouped(context.Background(), 20)
	require.NoError(t, err)
	require.Len(t, pending, len(admissionEvents))
	tx, err := w.Begin()
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	for _, event := range pending {
		start := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		err := h.processOrderedEventContext(ctx, event)
		cancel()
		require.ErrorIs(t, err, context.DeadlineExceeded, event.EventType)
		require.Less(t, time.Since(start), time.Second, event.EventType)
		var outcome string
		require.NoError(t, r.QueryRow("SELECT outcome FROM webhook_admission_receipts WHERE delivery_id=?", event.Sequence.DeliveryID).Scan(&outcome))
		require.Equal(t, "pending", outcome)
	}
	require.NoError(t, tx.Rollback())
	h.orderingService.Start()
	require.Eventually(t, func() bool {
		var n int
		return r.QueryRow("SELECT COUNT(*) FROM webhook_admission_receipts WHERE outcome='processed'").Scan(&n) == nil && n == len(admissionEvents)
	}, 5*time.Second, 20*time.Millisecond)
}

func TestDurableAdmissionMissingPayloadIsIsolated(t *testing.T) {
	router, cfg := setupWebhookTest()
	w, r, err := database.InitDB(filepath.Join(t.TempDir(), "mixed.db"))
	require.NoError(t, err)
	defer w.Close()
	defer r.Close()
	db := database.NewDBWrapper(w, r)
	h := newWebhookHandler(cfg, db, nil, nil)
	defer h.Shutdown()
	router.POST("/webhook", ValidateGitHubWebhook(cfg), h.Handle())

	bad := admissionEvents[2]
	good := admissionEvents[3]
	require.Equal(t, http.StatusAccepted, sendAdmission(router, cfg, bad, context.Background()).Code)
	require.Equal(t, http.StatusAccepted, sendAdmission(router, cfg, good, context.Background()).Code)
	_, err = w.Exec("UPDATE webhook_events SET raw_payload=NULL WHERE delivery_id=?", bad.delivery)
	require.NoError(t, err)
	_, err = w.Exec(`INSERT INTO webhook_events(delivery_id,event_type,sequence_id,github_timestamp,received_at,raw_payload,status,ordering_key,status_priority)
        VALUES ('old-missing','workflow_job',0,'2000-01-01T00:00:00Z','2000-01-01T00:00:00Z',NULL,'pending','job_legacy',1)`)
	require.NoError(t, err)
	for _, get := range []func() ([]*models.OrderedEvent, error){
		func() ([]*models.OrderedEvent, error) { return db.GetPendingEventsGrouped(context.Background(), 10) },
		func() ([]*models.OrderedEvent, error) { return db.GetPendingEventsByAge(context.Background(), 0, 10) },
	} {
		rows, err := get()
		require.NoError(t, err)
		require.Len(t, rows, 3)
	}
	h.orderingService.Start()
	require.Eventually(t, func() bool {
		var n int
		return r.QueryRow("SELECT COUNT(*) FROM webhook_events WHERE status='failed' AND failure_reason='missing_payload'").Scan(&n) == nil && n == 2
	}, 3*time.Second, 20*time.Millisecond)
	require.Eventually(t, func() bool {
		var state string
		return r.QueryRow("SELECT outcome FROM webhook_admission_receipts WHERE delivery_id=?", good.delivery).Scan(&state) == nil && state == "processed"
	}, 3*time.Second, 20*time.Millisecond)
	var reason string
	require.NoError(t, r.QueryRow("SELECT failure_reason FROM webhook_admission_receipts WHERE delivery_id=? AND outcome='failed'", bad.delivery).Scan(&reason))
	require.Equal(t, "missing_payload", reason)
	var disposition string
	require.NoError(t, r.QueryRow("SELECT failed_payload_disposition FROM webhook_admission_receipts WHERE delivery_id=?", bad.delivery).Scan(&disposition))
	require.Equal(t, "compact_missing", disposition)
	require.Equal(t, http.StatusUnprocessableEntity, sendAdmission(router, cfg, bad, context.Background()).Code)
	var legacy int
	require.NoError(t, r.QueryRow("SELECT COUNT(*) FROM webhook_admission_receipts WHERE delivery_id='old-missing'").Scan(&legacy))
	require.Zero(t, legacy)
}

func TestNativeEffectAndMarkerCommitAtomically(t *testing.T) {
	router, cfg := setupWebhookTest()
	w, r, err := database.InitDB(filepath.Join(t.TempDir(), "effect.db"))
	require.NoError(t, err)
	defer w.Close()
	defer r.Close()
	db := database.NewDBWrapper(w, r)
	h := newWebhookHandler(cfg, db, nil, nil)
	defer h.Shutdown()
	router.POST("/webhook", ValidateGitHubWebhook(cfg), h.Handle())
	event := admissionEvents[0]
	require.Equal(t, http.StatusAccepted, sendAdmission(router, cfg, event, context.Background()).Code)
	pending, err := db.GetPendingEventsGrouped(context.Background(), 10)
	require.NoError(t, err)
	require.Len(t, pending, 1)
	_, err = w.Exec(`CREATE TRIGGER fail_native_marker BEFORE UPDATE OF native_effect_committed ON webhook_admission_receipts
        WHEN NEW.native_effect_committed=1 BEGIN SELECT RAISE(ABORT,'fixture marker failure'); END`)
	require.NoError(t, err)
	require.Error(t, h.processOrderedEvent(pending[0]))
	var n int
	require.NoError(t, r.QueryRow("SELECT COUNT(*) FROM workflow_runs WHERE id=123").Scan(&n))
	require.Zero(t, n)
	require.NoError(t, r.QueryRow("SELECT native_effect_committed FROM webhook_admission_receipts WHERE delivery_id=? AND outcome='pending'", event.delivery).Scan(&n))
	require.Zero(t, n)
	_, err = w.Exec("DROP TRIGGER fail_native_marker")
	require.NoError(t, err)
	require.NoError(t, h.processOrderedEvent(pending[0]))
	require.NoError(t, r.QueryRow("SELECT native_effect_committed FROM webhook_admission_receipts WHERE delivery_id=? AND outcome='processed'", event.delivery).Scan(&n))
	require.Equal(t, 1, n)
}
