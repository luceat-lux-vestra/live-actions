package services

import (
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/currentpr"
	"github.com/stretchr/testify/require"
)

func backoffFixtureBody(t *testing.T, limit int, reset time.Time, typedRefusal bool) string {
	t.Helper()
	body := map[string]any{"data": map[string]any{"rateLimit": map[string]any{"cost": 1, "limit": limit, "remaining": 2, "resetAt": reset}}}
	if typedRefusal {
		body["errors"] = []map[string]string{{"type": "RATE_LIMITED"}}
	}
	raw, err := json.Marshal(body)
	require.NoError(t, err)
	return string(raw)
}

// The same typed evidence that constrains/qualifies dispatch must also
// qualify a primary reset extension. A contradictory body can never enlarge
// the shared REST/GraphQL stop, but an explicit refusal still stops the turn.
func TestCurrentGraphQLBackoffOnlyExtendsQualifiedReceipt(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	reset := now.Add(45 * time.Minute)
	for _, tc := range []struct {
		name, body, retry string
		limit             []string
		status            int
		want              time.Duration
	}{
		{name: "missing limit cannot extend", body: "{}", status: 200, want: 15 * time.Minute},
		{name: "invalid limit cannot extend", body: "{}", limit: []string{"0"}, status: 200, want: 15 * time.Minute},
		{name: "duplicate limit cannot extend", body: "{}", limit: []string{"5000", "5000"}, status: 200, want: 15 * time.Minute},
		{name: "contradictory reset cannot extend", body: backoffFixtureBody(t, 5000, reset.Add(-10*time.Minute), false), limit: []string{"5000"}, status: 200, want: 15 * time.Minute},
		{name: "contradictory limit cannot extend", body: backoffFixtureBody(t, 6000, reset, false), limit: []string{"5000"}, status: 200, want: 15 * time.Minute},
		{name: "typed refusal contradictory reset", body: backoffFixtureBody(t, 5000, reset.Add(time.Minute), true), limit: []string{"5000"}, status: 200, want: 15 * time.Minute},
		{name: "retry remains independently valid", body: backoffFixtureBody(t, 5000, reset.Add(time.Minute), false), limit: []string{"5000"}, status: 503, retry: "1200", want: 20 * time.Minute},
		{name: "429 contradictory reset", body: backoffFixtureBody(t, 5000, reset.Add(time.Minute), true), limit: []string{"5000"}, status: 429, want: 15 * time.Minute},
		{name: "header only remains valid", body: `{"data":null,"errors":[{"type":"RATE_LIMITED"}]}`, limit: []string{"5000"}, status: 200, want: 45 * time.Minute},
		{name: "nearby typed reset may extend", body: backoffFixtureBody(t, 5000, reset.Add(-time.Second), false), limit: []string{"5000"}, status: 200, want: 45 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &RunReconciler{interval: 15 * time.Minute, externalClock: func() time.Time { return now }}
			h := http.Header{}
			h.Set("X-RateLimit-Resource", "graphql")
			h.Set("X-RateLimit-Remaining", "0")
			h.Set("X-RateLimit-Reset", strconv.FormatInt(reset.Unix(), 10))
			for _, lim := range tc.limit {
				h.Add("X-RateLimit-Limit", lim)
			}
			if tc.retry != "" {
				h.Set("Retry-After", tc.retry)
			}
			_, err := r.readCurrentGraphQLResponse(&http.Response{StatusCode: tc.status, Header: h, Body: io.NopCloser(strings.NewReader(tc.body))}, currentpr.BatchPage{ActualDispatches: 1})
			if tc.status == 200 && currentpr.BodyHasSharedBackoff([]byte(tc.body)) {
				require.NoError(t, err, "typed refusal passes through for worker classification")
			} else {
				require.ErrorIs(t, err, currentpr.ErrSharedBackoff)
			}
			require.Equal(t, tc.want, r.retryAt.Sub(now))
		})
	}
}
