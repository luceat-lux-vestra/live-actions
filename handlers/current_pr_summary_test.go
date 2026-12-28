package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/currentpr"
	"github.com/gateixeira/live-actions/internal/services"
	"github.com/stretchr/testify/require"
)

type currentPRMock func(context.Context, int64, int64, bool) (services.CurrentPROverview, error)

func (m currentPRMock) Summary(ctx context.Context, repo, app int64, exclude bool) (services.CurrentPROverview, error) {
	return m(ctx, repo, app, exclude)
}
func TestCurrentPRSummaryAPISeparateAndExplicitCoverage(t *testing.T) {
	router, db, cfg := setupAPITest()
	cfg.Vars.GitHubHost = "github.com"
	h := NewAPIHandler(cfg, db)
	router.GET("/api/external-checks/current-prs", h.GetCurrentPRSummary())
	read := func(query string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/external-checks/current-prs"+query, nil))
		return w
	}
	w := read("")
	require.Equal(t, http.StatusOK, w.Code)
	var disabled services.CurrentPROverview
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &disabled))
	require.False(t, disabled.Enabled)
	require.False(t, disabled.Checks.Complete)
	called := 0
	h.SetCurrentPRProjection(currentPRMock(func(ctx context.Context, repo, app int64, exclude bool) (services.CurrentPROverview, error) {
		called++
		require.Equal(t, int64(12), repo)
		require.Equal(t, int64(77), app)
		require.True(t, exclude)
		_, ok := ctx.Deadline()
		require.True(t, ok)
		return services.CurrentPROverview{Enabled: true, AsOf: time.Now().UTC(), FreshnessSeconds: 1800, Summary: currentpr.Summary{Checks: currentpr.Coverage{Running: 5, Complete: false, UnknownRepositories: 1}, Statuses: currentpr.Coverage{Pending: 1, Complete: true}, Active: []currentpr.CheckPreview{{RepositoryID: 12, AppID: 77, NodeID: "opaque"}}}}, nil
	}))
	for _, query := range []string{"?repository_id=-1", "?app_id=-2", "?include_native=invalid"} {
		require.Equal(t, http.StatusBadRequest, read(query).Code)
	}
	require.Zero(t, called)
	w = read("?repository_id=12&app_id=77")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, 1, called)
	var got services.CurrentPROverview
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	require.True(t, got.Enabled)
	require.Equal(t, 5, got.Checks.Running)
	require.False(t, got.Checks.Complete)
	require.Equal(t, 1, got.Statuses.Pending)
	require.True(t, got.Statuses.Complete)
	require.Equal(t, "opaque", got.Active[0].NodeID)
	h.SetCurrentPRProjection(currentPRMock(func(_ context.Context, _, _ int64, exclude bool) (services.CurrentPROverview, error) {
		require.False(t, exclude)
		return services.CurrentPROverview{}, errors.New("internal read details must not escape")
	}))
	w = read("?include_native=true")
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	require.NotContains(t, w.Body.String(), "internal read details")
}

func TestCurrentPRSummaryWireIdentityIsExactDecimal(t *testing.T) {
	router, db, cfg := setupAPITest()
	h := NewAPIHandler(cfg, db)
	router.GET("/api/external-checks/current-prs", h.GetCurrentPRSummary())
	const repository = int64(9007199254740993)
	const app = int64(9223372036854775807)
	h.SetCurrentPRProjection(currentPRMock(func(_ context.Context, repo, appID int64, _ bool) (services.CurrentPROverview, error) {
		require.Equal(t, repository, repo)
		require.Equal(t, app, appID)
		return services.CurrentPROverview{Enabled: true, Summary: currentpr.Summary{
			Active:            []currentpr.CheckPreview{{RepositoryID: repository, AppID: app, NodeID: "check-opaque"}},
			PendingStatuses:   []currentpr.StatusPreview{{RepositoryID: repository, NodeID: "status-opaque"}},
			Providers:         []currentpr.ProviderOption{{ID: app, Label: "App"}},
			RepositoryOptions: []currentpr.RepositoryOption{{ID: repository, Label: "owner/repo"}},
		}}, nil
	}))
	w := httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/external-checks/current-prs?repository_id=9007199254740993&app_id=9223372036854775807", nil))
	require.Equal(t, http.StatusOK, w.Code)
	var wire struct {
		Active []struct {
			Repo string `json:"repository_id"`
			App  string `json:"app_id"`
		} `json:"active_checks"`
		Statuses []struct {
			Repo string `json:"repository_id"`
		} `json:"pending_statuses"`
		Providers []struct {
			ID string `json:"id"`
		} `json:"providers"`
		Repos []struct {
			ID string `json:"id"`
		} `json:"repository_options"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &wire))
	require.Equal(t, "9007199254740993", wire.Active[0].Repo)
	require.Equal(t, "9223372036854775807", wire.Active[0].App)
	require.Equal(t, wire.Active[0].Repo, wire.Statuses[0].Repo)
	require.Equal(t, wire.Active[0].App, wire.Providers[0].ID)
	require.Equal(t, wire.Active[0].Repo, wire.Repos[0].ID)
}
