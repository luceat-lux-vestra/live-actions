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
	page.RequireRateHeader = true
	// A header-only receipt can constrain quota on every actual response,
	// independently of status or the ability to read/qualify its body.
	page.RateHeader = parseCurrentGraphQLRate(resp.Header, r.externalTime())
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxReconciliationResponseBytes+1))
	bodyAvailable := err == nil && len(body) <= maxReconciliationResponseBytes
	if bodyAvailable {
		page.Body = body
	}
	// Defer primary-reset extension until the bounded response has been
	// inspected. Explicit Retry-After and HTTP refusal still stop both lanes.
	if retryAfter := hasCurrentGraphQLRetryAfter(resp.Header); retryAfter || resp.StatusCode != http.StatusOK {
		// Complete, bounded JSON may be delivered with a read error. It can
		// identify a refusal or disprove reset extension, but must not be
		// copied into page.Body or used to publish alias evidence.
		refusalBody := boundedCurrentGraphQLRefusalBody(body)
		if retryAfter || currentGraphQLHTTPRateRefusal(resp, refusalBody) {
			r.applyCurrentGraphQLBackoff(resp.Header, refusalBody)
			return page, currentpr.ErrSharedBackoff
		}
		return page, fmt.Errorf("current PR lookup HTTP %d", resp.StatusCode)
	}
	refusalBody := page.Body
	if !bodyAvailable {
		refusalBody = boundedCurrentGraphQLRefusalBody(body)
	}
	// A typed global refusal stops both lanes regardless of the presence or
	// agreement of a quota receipt. If the read failed, preserve only this
	// refusal decision and never let the worker publish the partial body.
	if currentpr.BodyHasSharedBackoff(refusalBody) {
		r.applyCurrentGraphQLBackoff(resp.Header, refusalBody)
		if !bodyAvailable {
			return page, currentpr.ErrSharedBackoff
		}
		return page, nil
	}
	// Exhaustion stops this turn even if the receipt is incomplete or its
	// bounded body cannot be read. Only independent, noncontradictory
	// primary evidence may extend the stop beyond the minimum.
	if currentGraphQLExhausted(resp.Header, page.RateHeader) {
		r.applyCurrentGraphQLBackoff(resp.Header, refusalBody)
		return page, currentpr.ErrSharedBackoff
	}
	if !bodyAvailable {
		return page, fmt.Errorf("current PR response unavailable or oversized")
	}
	if resource := resp.Header.Get("X-RateLimit-Resource"); len(resp.Header.Values("X-RateLimit-Resource")) > 1 || (resource != "" && resource != "graphql") {
		return page, fmt.Errorf("current PR lookup rate category unverified")
	}
	return page, nil
}

// Require one complete bounded JSON document before interpreting refusal
// text. Incomplete, malformed or oversized bytes convey no such evidence;
// explicit HTTP status and retry headers are handled independently.
func boundedCurrentGraphQLRefusalBody(body []byte) []byte {
	if len(body) <= maxReconciliationResponseBytes && json.Valid(body) {
		return body
	}
	return nil
}

// Reuse the existing HTTP refusal classifier without rereading the network
// stream: it only inspects the bounded response copy for a 403 message.
func currentGraphQLHTTPRateRefusal(resp *http.Response, body []byte) bool {
	copyResponse := *resp
	copyResponse.Body = io.NopCloser(bytes.NewReader(body))
	return isReconciliationRateLimited(&copyResponse)
}

// Typed primary quota evidence from an actual GraphQL HTTP response. A
// receipt alone can constrain bounds, never authorize expansion. No REST
// category, duplicate/missing/malformed value, or implausible reset is
// eligible. Receipt validation does not rewrite GraphQL data.
func parseCurrentGraphQLRate(h http.Header, now time.Time) *currentpr.HeaderRateEvidence {
	if len(h.Values("X-RateLimit-Resource")) != 1 || h.Get("X-RateLimit-Resource") != "graphql" ||
		len(h.Values("X-RateLimit-Limit")) != 1 || len(h.Values("X-RateLimit-Remaining")) != 1 ||
		len(h.Values("X-RateLimit-Reset")) != 1 {
		return nil
	}
	limit, e1 := strconv.Atoi(h.Get("X-RateLimit-Limit"))
	remaining, e2 := strconv.Atoi(h.Get("X-RateLimit-Remaining"))
	reset, e3 := strconv.ParseInt(h.Get("X-RateLimit-Reset"), 10, 64)
	at := time.Unix(reset, 0)
	if e1 != nil || e2 != nil || e3 != nil || limit <= 0 || remaining < 0 || remaining > limit ||
		!at.After(now) || at.After(now.Add(currentpr.PrimaryResetHorizon)) {
		return nil
	}
	return &currentpr.HeaderRateEvidence{Limit: limit, Remaining: remaining, ResetAt: at}
}

// An ambiguous Retry-After still signals a shared stop, but only one
// well-formed positive seconds value may extend the default window.
func hasCurrentGraphQLRetryAfter(h http.Header) bool {
	for _, value := range h.Values("Retry-After") {
		if value != "" {
			return true
		}
	}
	return false
}

func currentGraphQLRetryAfterUntil(h http.Header, now time.Time) time.Time {
	if len(h.Values("Retry-After")) != 1 {
		return time.Time{}
	}
	seconds, err := strconv.ParseInt(h.Get("Retry-After"), 10, 32)
	if err != nil || seconds <= 0 {
		return time.Time{}
	}
	return now.Add(time.Duration(seconds) * time.Second)
}

// An explicit exhausted GraphQL category still signals a shared stop
// without a usable limit or reset. This evidence alone cannot extend it.
func currentGraphQLExhausted(h http.Header, receipt *currentpr.HeaderRateEvidence) bool {
	if receipt != nil {
		return receipt.Remaining == 0
	}
	return len(h.Values("X-RateLimit-Resource")) == 1 && h.Get("X-RateLimit-Resource") == "graphql" &&
		len(h.Values("X-RateLimit-Remaining")) == 1 && h.Get("X-RateLimit-Remaining") == "0"
}

// All GraphQL refusals use the same shared external clock as dispatch
// eligibility. Valid Retry-After or qualified GraphQL reset evidence can
// extend the minimum stop, but no response shortens an established window.
func (r *RunReconciler) applyCurrentGraphQLBackoff(h http.Header, body []byte) {
	now := r.externalTime()
	until := now.Add(max(r.interval, time.Minute))
	if retryAfter := currentGraphQLRetryAfterUntil(h, now); retryAfter.After(until) {
		until = retryAfter
	}
	if reset := currentpr.ExhaustedHeaderReset(parseCurrentGraphQLRate(h, now), body, now); reset.After(until) {
		until = reset
	}
	if until.After(r.retryAt) {
		r.retryAt = until
	}
}
