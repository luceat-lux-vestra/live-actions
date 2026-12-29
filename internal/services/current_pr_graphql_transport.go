package services

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gateixeira/live-actions/internal/currentpr"
)

// The only POST admitted here is the fixed internally generated read query
// to the already configured public GitHub API. No arbitrary endpoint, user
// GraphQL input, mutation or external provider credential is accepted.
func (r *RunReconciler) isCurrentGraphQLDispatch(req *http.Request) bool {
	return r.external != nil && r.external.current != nil && r.apiBase == "https://api.github.com" &&
		req.Method == http.MethodPost && req.URL.Scheme == "https" && req.URL.Host == "api.github.com" &&
		req.URL.Path == "/graphql" && req.URL.RawPath == "" && req.URL.RawQuery == "" && req.URL.Fragment == "" && req.URL.User == nil
}
func (r *RunReconciler) currentGraphQLReader(client *http.Client, shared *cappedExternalCheckTransport) currentpr.BoundedReader {
	return func(ctx context.Context, request currentpr.BatchRequest, remaining int) (currentpr.BatchPage, error) {
		page := currentpr.BatchPage{}
		if r.externalTime().Before(r.retryAt) {
			return page, currentpr.ErrSharedBackoff
		}
		req, err := r.currentGraphQLRequest(ctx, request, remaining, shared.remaining)
		if err != nil {
			return page, err
		}
		// Exact physical dispatch accounting and reserve remain shared.
		// GraphQL's fixed POST never follows a redirect.
		c := *client
		c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		c.Transport = &cappedExternalCheckTransport{next: shared, remaining: remaining}
		before := externalWireDispatches(c.Transport)
		if before < 0 {
			return currentpr.BatchPage{ActualDispatches: -1}, currentpr.ErrInvalidDispatchAccounting
		}
		resp, err := c.Do(req)
		after := externalWireDispatches(c.Transport)
		if after < before {
			return currentpr.BatchPage{ActualDispatches: -1}, currentpr.ErrInvalidDispatchAccounting
		}
		page.ActualDispatches = after - before
		if err != nil {
			if isExternalSweepBudgetError(err) || errors.Is(err, errExternalCheckSweepDeadline) {
				return page, err
			}
			return page, fmt.Errorf("current PR lookup transport unavailable")
		}
		return r.readCurrentGraphQLResponse(resp, page)
	}
}

func (r *RunReconciler) currentGraphQLRequest(ctx context.Context, request currentpr.BatchRequest, remaining, sharedRemaining int) (*http.Request, error) {
	if remaining <= 0 || remaining > sharedRemaining || len(request.Aliases) < 1 || len(request.Aliases) > 5 ||
		!strings.HasPrefix(request.Query, "query CurrentPRInventory(") || strings.Contains(request.Query, "mutation") {
		return nil, fmt.Errorf("invalid internal current PR query envelope")
	}
	encoded, err := json.Marshal(map[string]any{"query": request.Query, "variables": request.Variables})
	if err != nil || len(encoded) > 64<<10 {
		return nil, fmt.Errorf("invalid current PR query body")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.apiBase+"/graphql", bytes.NewReader(encoded))
	if err != nil || !r.isCurrentGraphQLDispatch(req) {
		return nil, fmt.Errorf("invalid fixed GraphQL route")
	}
	req.Header.Set("Authorization", "Bearer "+r.token)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("Content-Type", "application/json")
	return req, nil
}

func (r *RunReconciler) readCurrentGraphQLResponse(resp *http.Response, page currentpr.BatchPage) (currentpr.BatchPage, error) {
	defer resp.Body.Close()
	// Explicit provider retry guidance is shared across current and
	// historical lookups, even on non-rate-specific HTTP responses.
	if resp.Header.Get("Retry-After") != "" {
		r.applyReconciliationRateBackoff(resp)
		return page, currentpr.ErrSharedBackoff
	}
	if resp.StatusCode != http.StatusOK {
		if isReconciliationRateLimited(resp) {
			r.applyReconciliationRateBackoff(resp)
			return page, currentpr.ErrSharedBackoff
		}
		return page, fmt.Errorf("current PR lookup HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxReconciliationResponseBytes+1))
	if err != nil || len(body) > maxReconciliationResponseBytes {
		return page, fmt.Errorf("current PR response unavailable or oversized")
	}
	// A typed global refusal stops both lanes even if its quota-category
	// header is unavailable or contradictory; only qualified GraphQL
	// headers may extend that shared window to an explicit primary reset.
	if currentpr.BodyHasSharedBackoff(body) {
		r.applyCurrentGraphQLBodyBackoff()
		r.extendCurrentGraphQLReset(resp.Header)
		page.Body = body
		return page, nil
	}
	if resource := resp.Header.Get("X-RateLimit-Resource"); len(resp.Header.Values("X-RateLimit-Resource")) > 1 || (resource != "" && resource != "graphql") {
		return page, fmt.Errorf("current PR lookup rate category unverified")
	}
	page.Body = body
	return page, nil
}

// The fixed GraphQL route has independent primary points. Respect a
// qualified exhausted GraphQL reset header without using REST core evidence
// or shortening the shared refusal window.
func (r *RunReconciler) extendCurrentGraphQLReset(h http.Header) {
	if len(h.Values("X-RateLimit-Resource")) != 1 || h.Get("X-RateLimit-Resource") != "graphql" ||
		len(h.Values("X-RateLimit-Remaining")) != 1 || h.Get("X-RateLimit-Remaining") != "0" ||
		len(h.Values("X-RateLimit-Reset")) != 1 {
		return
	}
	reset, err := strconv.ParseInt(h.Get("X-RateLimit-Reset"), 10, 64)
	until := time.Unix(reset, 0)
	now := r.externalTime()
	if err == nil && until.After(now) && !until.After(now.Add(2*time.Hour)) && until.After(r.retryAt) {
		r.retryAt = until
	}
}

func (r *RunReconciler) applyCurrentGraphQLBodyBackoff() {
	// HTTP 200 GraphQL shared rate errors may lack Retry-After. Use the
	// existing minimum backoff cadence and never shorten a stronger one.
	until := r.externalTime().Add(max(r.interval, time.Minute))
	if until.After(r.retryAt) {
		r.retryAt = until
	}
}
