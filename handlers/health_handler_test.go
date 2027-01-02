package handlers

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	_ "modernc.org/sqlite"
)

type fakeQueueStats struct {
	length, capacity int
}

func (f fakeQueueStats) IngestQueueLen() int { return f.length }
func (f fakeQueueStats) IngestQueueCap() int { return f.capacity }

func newInMemoryDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func newClosedDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	require.NoError(t, err)
	require.NoError(t, db.Close())
	return db
}

func runReadyz(t *testing.T, h gin.HandlerFunc) (int, map[string]any) {
	t.Helper()
	return runReadyzWithContext(t, context.Background(), h)
}

func runReadyzWithContext(t *testing.T, ctx context.Context, h gin.HandlerFunc) (int, map[string]any) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.GET("/readyz", h)
	w := httptest.NewRecorder()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "/readyz", nil)
	r.ServeHTTP(w, req)
	var body map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	return w.Code, body
}

func TestReadyzHandler_HealthyAllChecks(t *testing.T) {
	writeDB := newInMemoryDB(t)
	readDB := newInMemoryDB(t)
	queue := fakeQueueStats{length: 10, capacity: 1000}

	code, body := runReadyz(t, ReadyzHandler(writeDB, readDB, queue))

	assert.Equal(t, http.StatusOK, code)
	assert.Equal(t, "ready", body["status"])
	checks := body["checks"].(map[string]any)
	assert.Equal(t, "ok", checks["write_db"])
	assert.Equal(t, "ok", checks["read_db"])
	assert.Equal(t, "ok", checks["ingest_queue"])
}

func TestReadyzHandler_WriteDBDown(t *testing.T) {
	writeDB := newClosedDB(t)
	readDB := newInMemoryDB(t)
	queue := fakeQueueStats{length: 0, capacity: 1000}

	code, body := runReadyz(t, ReadyzHandler(writeDB, readDB, queue))

	assert.Equal(t, http.StatusServiceUnavailable, code)
	assert.Equal(t, "not_ready", body["status"])
	checks := body["checks"].(map[string]any)
	assert.Contains(t, checks["write_db"], "error")
	assert.Equal(t, "ok", checks["read_db"])
}

func TestReadyzHandler_QueueSaturated(t *testing.T) {
	writeDB := newInMemoryDB(t)
	readDB := newInMemoryDB(t)
	// 950 / 1000 = 0.95 → saturated.
	queue := fakeQueueStats{length: 950, capacity: 1000}

	code, body := runReadyz(t, ReadyzHandler(writeDB, readDB, queue))

	assert.Equal(t, http.StatusServiceUnavailable, code)
	assert.Equal(t, "not_ready", body["status"])
	checks := body["checks"].(map[string]any)
	assert.Equal(t, "saturated", checks["ingest_queue"])
}

func TestReadyzHandler_NilQueueIsTolerated(t *testing.T) {
	writeDB := newInMemoryDB(t)
	readDB := newInMemoryDB(t)

	code, body := runReadyz(t, ReadyzHandler(writeDB, readDB, nil))

	assert.Equal(t, http.StatusOK, code)
	assert.Equal(t, "ready", body["status"])
	checks := body["checks"].(map[string]any)
	_, hasQueueKey := checks["ingest_queue"]
	assert.False(t, hasQueueKey, "queue checks should be omitted when no provider is supplied")
}

type fakeDurableQueueStats struct {
	fakeQueueStats
	usage database.WebhookAdmissionUsage
	err   error
}

func (f fakeDurableQueueStats) WebhookAdmissionUsage(context.Context) (database.WebhookAdmissionUsage, error) {
	return f.usage, f.err
}

func TestReadyzDurableAdmissionCapacity(t *testing.T) {
	for _, test := range []struct {
		name           string
		usage          database.WebhookAdmissionUsage
		err            error
		errorCategory  string
		expectedStatus int
		state          string
	}{
		{"healthy", database.WebhookAdmissionUsage{PendingRows: 1, PendingPayloadBytes: 5, FailedRows: 1, FailedPayloadBytes: 5, RowLimit: 10, PayloadByteLimit: 100}, nil, "", http.StatusOK, "ok"},
		{"row cap", database.WebhookAdmissionUsage{PendingRows: 10, FailedRows: 8, RowLimit: 10, PayloadByteLimit: 100}, nil, "", http.StatusServiceUnavailable, "saturated"},
		{"byte cap", database.WebhookAdmissionUsage{PendingPayloadBytes: 100, FailedPayloadBytes: 70, RowLimit: 10, PayloadByteLimit: 100}, nil, "", http.StatusServiceUnavailable, "saturated"},
		{"legacy failure pressure does not starve pending", database.WebhookAdmissionUsage{PendingRows: 1, PendingPayloadBytes: 1, FailedRows: 20, FailedPayloadBytes: 200, RowLimit: 10, PayloadByteLimit: 100}, nil, "", http.StatusOK, "ok"},
		{"unavailable", database.WebhookAdmissionUsage{}, errors.New("private error text"), "database_error", http.StatusServiceUnavailable, "unavailable"},
		{"inconsistent accounting", database.WebhookAdmissionUsage{}, database.ErrAdmissionState, "inconsistent_state", http.StatusServiceUnavailable, "unavailable"},
		{"read deadline", database.WebhookAdmissionUsage{}, context.DeadlineExceeded, "deadline", http.StatusServiceUnavailable, "unavailable"},
	} {
		t.Run(test.name, func(t *testing.T) {
			q := fakeDurableQueueStats{fakeQueueStats: fakeQueueStats{length: 0, capacity: 64}, usage: test.usage, err: test.err}
			code, body := runReadyz(t, ReadyzHandler(newInMemoryDB(t), newInMemoryDB(t), q))
			require.Equal(t, test.expectedStatus, code)
			checks := body["checks"].(map[string]any)
			require.Equal(t, test.state, checks["durable_admission"])
			require.Equal(t, "ok", checks["ingest_queue"])
			if test.err == nil {
				require.EqualValues(t, test.usage.FailedRows, checks["durable_failed_rows"])
				require.EqualValues(t, test.usage.FailedPayloadBytes, checks["durable_failed_payload_bytes"])
				require.NotContains(t, checks, "durable_admission_error")
			} else {
				require.Equal(t, test.errorCategory, checks["durable_admission_error"])
				require.NotContains(t, checks, "durable_pending_rows")
			}
		})
	}
}

type durableReadFixture struct {
	fakeQueueStats
	read func(context.Context) (database.WebhookAdmissionUsage, error)
}

func (q durableReadFixture) WebhookAdmissionUsage(ctx context.Context) (database.WebhookAdmissionUsage, error) {
	return q.read(ctx)
}

func TestReadyzDurableReadSharesProbeBudget(t *testing.T) {
	q := durableReadFixture{read: func(ctx context.Context) (database.WebhookAdmissionUsage, error) {
		deadline, ok := ctx.Deadline()
		require.True(t, ok, "usage read must not use the raw request context")
		require.Positive(t, time.Until(deadline))
		require.LessOrEqual(t, time.Until(deadline), 2*time.Second)
		return database.WebhookAdmissionUsage{}, database.ErrAdmissionState
	}}
	code, body := runReadyz(t, ReadyzHandler(newInMemoryDB(t), newInMemoryDB(t), q))
	require.Equal(t, http.StatusServiceUnavailable, code)
	require.Equal(t, "inconsistent_state", body["checks"].(map[string]any)["durable_admission_error"])
}

func TestReadyzDurableReadHonorsEarlierRequestDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	q := durableReadFixture{read: func(probe context.Context) (database.WebhookAdmissionUsage, error) {
		want, _ := ctx.Deadline()
		got, ok := probe.Deadline()
		require.True(t, ok)
		require.Equal(t, want, got)
		select {
		case <-probe.Done():
			return database.WebhookAdmissionUsage{}, errors.New("private driver interrupt message")
		case <-time.After(time.Second):
			t.Fatal("probe did not propagate the earlier request deadline")
			return database.WebhookAdmissionUsage{}, nil
		}
	}}
	code, body := runReadyzWithContext(t, ctx, ReadyzHandler(nil, nil, q))
	require.Equal(t, http.StatusServiceUnavailable, code)
	checks := body["checks"].(map[string]any)
	require.Equal(t, "unavailable", checks["durable_admission"])
	require.Equal(t, "deadline", checks["durable_admission_error"])
	encoded, err := json.Marshal(body)
	require.NoError(t, err)
	require.NotContains(t, string(encoded), "private driver interrupt message")
}

func TestReadyzDurableReadDistinguishesUnmigratedSchema(t *testing.T) {
	scratch := newInMemoryDB(t)
	// Empty scratch database: the actual driver returns SQLITE_ERROR for the
	// absent schema-18 projection, though both pool pings are successful.
	db := database.NewDBWrapper(scratch, scratch)
	t.Cleanup(db.StopExternalQueries)
	q := durableReadFixture{read: db.WebhookAdmissionUsage}
	code, body := runReadyz(t, ReadyzHandler(scratch, scratch, q))
	require.Equal(t, http.StatusServiceUnavailable, code)
	checks := body["checks"].(map[string]any)
	require.Equal(t, "ok", checks["write_db"])
	require.Equal(t, "ok", checks["read_db"])
	require.Equal(t, "unavailable", checks["durable_admission"])
	require.Equal(t, "schema_or_query_error", checks["durable_admission_error"])
}

func TestReadyzDurableReadWaitsNoLongerThanProbeOnBusyPool(t *testing.T) {
	scratch := newInMemoryDB(t)
	// Hold the sole scratch pool connection. This exercises the actual
	// database/sql wait and context propagation through the usage query.
	scratch.SetMaxOpenConns(1)
	conn, err := scratch.Conn(context.Background())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	db := database.NewDBWrapper(scratch, scratch)
	t.Cleanup(db.StopExternalQueries)
	q := durableReadFixture{read: db.WebhookAdmissionUsage}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	code, body := runReadyzWithContext(t, ctx, ReadyzHandler(nil, nil, q))
	require.Equal(t, http.StatusServiceUnavailable, code)
	checks := body["checks"].(map[string]any)
	require.Equal(t, "unavailable", checks["durable_admission"])
	require.Equal(t, "deadline", checks["durable_admission_error"])
}
