// Offline-only GraphQL shape experiment. No network, credentials, source
// integration, or mutation API. Official schema shape is a design input;
// these synthetic fixtures do not establish live schema/permission parity.
package currentpr

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"
)

var unverified = errors.New("incomplete or contradictory sampled GraphQL evidence")

type BigID int64

func (id *BigID) UnmarshalJSON(raw []byte) error {
	if len(raw) > 0 && raw[0] == '"' {
		var s string
		if json.Unmarshal(raw, &s) != nil {
			return unverified
		}
		raw = []byte(s)
	}
	if len(raw) == 0 || bytes.IndexFunc(raw, func(r rune) bool { return r < '0' || r > '9' }) >= 0 {
		return unverified
	}
	n, err := strconv.ParseInt(string(raw), 10, 64)
	if err != nil || n <= 0 || string(raw) != strconv.FormatInt(n, 10) {
		return unverified
	}
	*id = BigID(n)
	return nil
}

type envelope struct {
	Data   map[string]json.RawMessage
	Errors []struct {
		Path []json.RawMessage
		Type string
	}
}

// Only a known alias with non-null data and no associated error is eligible.
// A top-level/unattributable error (incl missing rate-limit field) invalidates
// the whole batch. Individual alias errors cannot make them zero.
func qualifiedAliases(raw []byte, expected []string) (map[string]json.RawMessage, error) {
	var e envelope
	if json.Unmarshal(raw, &e) != nil {
		return nil, unverified
	}
	// A provider can return a global rate-limit error with null/absent
	// data. Preserve shared stop semantics before inspecting aliases.
	for _, v := range e.Errors {
		if v.Type == "RATE_LIMITED" || v.Type == "ABUSE_DETECTED" {
			return nil, ErrSharedBackoff
		}
	}
	if e.Data == nil {
		return nil, unverified
	}
	allowed := map[string]bool{"rateLimit": true}
	output := map[string]json.RawMessage{}
	for _, alias := range expected {
		if alias == "" || allowed[alias] {
			return nil, unverified
		}
		allowed[alias] = true
		if v := e.Data[alias]; len(v) > 0 && !bytes.Equal(bytes.TrimSpace(v), []byte("null")) {
			output[alias] = v
		}
	}
	for k := range e.Data {
		if !allowed[k] {
			return nil, unverified
		}
	}
	for _, v := range e.Errors {
		if len(v.Path) == 0 {
			return nil, unverified
		}
		var name string
		if json.Unmarshal(v.Path[0], &name) != nil || !allowed[name] || name == "rateLimit" {
			return nil, unverified
		}
		delete(output, name)
	}
	return output, nil
}

type Repo struct {
	ID             string
	FullDatabaseID BigID `json:"fullDatabaseId"`
	NameWithOwner  string
}

func (r Repo) exact(want Repo) bool {
	return r.ID != "" && r.FullDatabaseID > 0 && r.ID == want.ID && r.FullDatabaseID == want.FullDatabaseID
}

type PageInfo struct {
	HasNextPage *bool
	EndCursor   *string
}
type Connection[T any] struct {
	TotalCount *int
	PageInfo   *PageInfo
	Nodes      []T
}
type cursor struct {
	started, done    bool
	total, seenCount int
	next             string
	previous         map[string]bool
	pages            int
}

// Every separately addressed repo/HEAD owns one independent cursor. A
// shifted total or repeated cursor invalidates that alias rather than
// silently blending pages of different rollup samples.
func (c *cursor) validate(total *int, info *PageInfo, n int, after string) error {
	if c.done || c.pages >= 5 || total == nil || *total < 0 || *total > 500 || info == nil || info.HasNextPage == nil || n > 100 || after != c.next {
		return unverified
	}
	if c.started && c.total != *total {
		return unverified
	}
	if c.previous == nil {
		c.previous = map[string]bool{}
	}
	c.started = true
	c.pages++
	c.total = *total
	c.seenCount += n
	if c.seenCount > c.total {
		return unverified
	}
	if *info.HasNextPage {
		if c.pages >= 5 || n == 0 || info.EndCursor == nil || *info.EndCursor == "" || c.previous[*info.EndCursor] || c.seenCount >= c.total {
			return unverified
		}
		c.next = *info.EndCursor
		c.previous[c.next] = true
	} else {
		if c.seenCount != c.total {
			return unverified
		}
		c.done = true
		c.next = ""
	}
	return nil
}
func validSHA(sha string) bool { _, err := hex.DecodeString(sha); return len(sha) == 40 && err == nil }

type Pull struct {
	Number                         int
	State, HeadRefOid              string
	BaseRepository, HeadRepository *Repo
}
type PRResult struct {
	Repo
	PullRequests *Connection[Pull]
}
type Inventory struct {
	Want                Repo
	pages               cursor
	Numbers             map[int]bool
	Heads               map[string][]int
	UnknownAssociations int
	Failed              bool
}

func (i *Inventory) add(raw []byte, after string) (err error) {
	defer func() {
		if err != nil {
			i.Failed = true
		}
	}()
	if i.Failed {
		return unverified
	}
	var res PRResult
	if json.Unmarshal(raw, &res) != nil || res.ID == "" || res.FullDatabaseID <= 0 || res.FullDatabaseID != i.Want.FullDatabaseID ||
		!strings.EqualFold(res.NameWithOwner, i.Want.NameWithOwner) || res.PullRequests == nil || res.PullRequests.Nodes == nil {
		return unverified
	}
	if i.Want.ID == "" {
		i.Want.ID = res.ID
	}
	if !res.Repo.exact(i.Want) {
		return unverified
	}
	if err = i.pages.validate(res.PullRequests.TotalCount, res.PullRequests.PageInfo, len(res.PullRequests.Nodes), after); err != nil {
		return err
	}
	if i.Numbers == nil {
		i.Numbers = map[int]bool{}
		i.Heads = map[string][]int{}
	}
	for _, pr := range res.PullRequests.Nodes {
		if pr.Number <= 0 || i.Numbers[pr.Number] || pr.State != "OPEN" || !validSHA(pr.HeadRefOid) || pr.BaseRepository == nil || !pr.BaseRepository.exact(i.Want) {
			return unverified
		}
		i.Numbers[pr.Number] = true
		if pr.HeadRepository == nil || !pr.HeadRepository.exact(i.Want) {
			i.UnknownAssociations++
			continue
		}
		sha := strings.ToLower(pr.HeadRefOid)
		i.Heads[sha] = append(i.Heads[sha], pr.Number)
	}
	return nil
}
func (i Inventory) complete() bool { return !i.Failed && i.pages.done && i.UnknownAssociations == 0 }

type Commit struct {
	Oid        string
	Repository Repo
}

func (c Commit) matches(repo Repo, sha string) bool {
	return c.Repository.exact(repo) && validSHA(c.Oid) && strings.EqualFold(c.Oid, sha)
}

type App struct {
	ID, Slug, Name string
	DatabaseID     *int64 `json:"databaseId"`
}
type AppReceipt struct {
	ID, Slug, Owner string
	NumericID       int64
	Admitted        bool
}

// GraphQL App exposes no owner. This fixture accepts only an independently
// trusted same-app mapping for parity with REST's native exclusion predicate.
func (a *App) classify(receipts map[string]AppReceipt) (native, nativeUnknown bool, providerID int64) {
	if a == nil {
		return false, false, -1
	}
	providerID = -1
	if a.ID != "" && a.DatabaseID != nil && *a.DatabaseID > 0 {
		providerID = *a.DatabaseID
	}
	if a.Slug != "github-actions" {
		return false, false, providerID
	}
	receipt, ok := receipts[a.ID]
	if !ok && providerID > 0 {
		receipt, ok = receipts[AdmittedAppKey(providerID)]
		// Admitted webhook metadata has numeric app identity, not the
		// GraphQL opaque node ID. Only the explicitly marked admitted source
		// can bind exact numeric ID+slug to its verified owner.
		ok = ok && receipt.Admitted && receipt.ID == ""
	} else {
		ok = ok && !receipt.Admitted && receipt.ID == a.ID
	}
	if !ok || providerID <= 0 || receipt.NumericID != providerID || receipt.Slug != a.Slug || receipt.Owner == "" {
		return false, true, providerID
	}
	return receipt.Owner == "github", false, providerID
}

func AdmittedAppKey(id int64) string { return "admitted:" + strconv.FormatInt(id, 10) }

type Suite struct {
	Repository Repo
	Commit     Commit
	App        *App
}
type ContextNode struct {
	Type                             string `json:"__typename"`
	ID, Name, Status, Context, State string
	Conclusion                       *string
	CompletedAt, StartedAt           *time.Time
	Repository                       *Repo
	CheckSuite                       *Suite
	Commit                           *Commit
}
type Contexts struct {
	Connection[ContextNode]
	CheckRunCount, StatusContextCount *int
}
type Rollup struct {
	Commit   *Commit
	Contexts *Contexts
}
type Object struct {
	Type string `json:"__typename"`
	Commit
	StatusCheckRollup *Rollup
}
type HeadResult struct {
	Repo
	Object *Object
}
type CheckSample struct {
	NodeID, Name, Provider, Status           string
	AppID                                    int64
	Native, NativeUnknown, TimingUnavailable bool
}
type StatusSample struct{ NodeID, Context, State string }

func boundedLabel(value string) string {
	runes := []rune(value)
	if len(runes) > 256 {
		return string(runes[:256])
	}
	return value
}

type Head struct {
	Want                                          Repo
	SHA                                           string
	pages                                         cursor
	checks, statuses                              int
	totalChecks, totalStatuses                    int
	nodeIDs, contexts                             map[string]bool
	Failed, NativeUnknown                         bool
	Running, Pending, Completed                   int
	NativeRunning, NativePending, NativeCompleted int
	TimingUnavailable                             int
	StatusPending, StatusTerminal                 int
	Rows                                          []CheckSample
	StatusRows                                    []StatusSample
}

func (h *Head) add(raw []byte, after string, receipts map[string]AppReceipt) (err error) {
	defer func() {
		if err != nil {
			h.Failed = true
		}
	}()
	if h.Failed {
		return unverified
	}
	var res HeadResult
	if json.Unmarshal(raw, &res) != nil || !res.Repo.exact(h.Want) || !strings.EqualFold(res.NameWithOwner, h.Want.NameWithOwner) || res.Object == nil || res.Object.Type != "Commit" ||
		!res.Object.Commit.matches(h.Want, h.SHA) || res.Object.StatusCheckRollup == nil {
		return unverified
	}
	roll := res.Object.StatusCheckRollup
	if roll.Commit == nil || !roll.Commit.matches(h.Want, h.SHA) || roll.Contexts == nil {
		return unverified
	}
	ctx := roll.Contexts
	if ctx.Nodes == nil || ctx.TotalCount == nil || ctx.CheckRunCount == nil || ctx.StatusContextCount == nil || *ctx.CheckRunCount < 0 || *ctx.StatusContextCount < 0 ||
		*ctx.CheckRunCount > *ctx.TotalCount || *ctx.StatusContextCount != *ctx.TotalCount-*ctx.CheckRunCount {
		return unverified
	}
	if h.pages.started && (*ctx.CheckRunCount != h.totalChecks || *ctx.StatusContextCount != h.totalStatuses) {
		return unverified
	}
	h.totalChecks = *ctx.CheckRunCount
	h.totalStatuses = *ctx.StatusContextCount
	if err = h.pages.validate(ctx.TotalCount, ctx.PageInfo, len(ctx.Nodes), after); err != nil {
		return err
	}
	if h.nodeIDs == nil {
		h.nodeIDs = map[string]bool{}
		h.contexts = map[string]bool{}
	}
	for _, row := range ctx.Nodes {
		if row.ID == "" || h.nodeIDs[row.ID] {
			return unverified
		}
		h.nodeIDs[row.ID] = true // opaque node ID; never decode or truncate
		switch row.Type {
		case "CheckRun":
			if row.Repository == nil || !row.Repository.exact(h.Want) || row.CheckSuite == nil || !row.CheckSuite.Repository.exact(h.Want) || !row.CheckSuite.Commit.matches(h.Want, h.SHA) {
				return unverified
			}
			h.checks++
			native, unknown, appID := row.CheckSuite.App.classify(receipts)
			label := "Unidentified provider"
			if app := row.CheckSuite.App; app != nil && appID > 0 {
				label = app.Name
				if label == "" {
					label = app.Slug
				}
				if label == "" {
					label = "App " + strconv.FormatInt(appID, 10)
				}
			}
			timingUnavailable := false
			h.NativeUnknown = h.NativeUnknown || unknown
			if row.Status != "COMPLETED" && (row.Conclusion != nil || row.CompletedAt != nil) {
				return unverified
			}
			switch row.Status {
			case "IN_PROGRESS":
				h.Running++
				if native {
					h.NativeRunning++
				}
			case "QUEUED", "WAITING", "REQUESTED", "PENDING":
				h.Pending++
				if native {
					h.NativePending++
				}
			case "COMPLETED":
				if row.Conclusion == nil || row.CompletedAt == nil || row.CompletedAt.IsZero() {
					return unverified
				}
				if row.StartedAt != nil && row.CompletedAt.Before(*row.StartedAt) {
					if !(native && *row.Conclusion == "SKIPPED") {
						return unverified
					}
					h.TimingUnavailable++ // verified native terminal status only; no duration
					timingUnavailable = true
				}
				switch *row.Conclusion {
				case "ACTION_REQUIRED", "CANCELLED", "FAILURE", "NEUTRAL", "SUCCESS", "SKIPPED", "STALE", "TIMED_OUT", "STARTUP_FAILURE":
				default:
					return unverified
				}
				h.Completed++
				if native {
					h.NativeCompleted++
				}
			default:
				return unverified
			}
			h.Rows = append(h.Rows, CheckSample{row.ID, boundedLabel(row.Name), boundedLabel(label), row.Status, appID, native, unknown, timingUnavailable})
		case "StatusContext":
			context := strings.ToLower(row.Context)
			if strings.TrimSpace(context) == "" || h.contexts[context] || row.Commit == nil || !row.Commit.matches(h.Want, h.SHA) {
				return unverified
			}
			h.contexts[context] = true
			h.statuses++
			switch row.State {
			case "PENDING":
				h.StatusPending++
			case "ERROR", "FAILURE", "SUCCESS":
				h.StatusTerminal++
			// EXPECTED is not proof of a published pending status.
			default:
				return unverified
			}
			h.StatusRows = append(h.StatusRows, StatusSample{row.ID, boundedLabel(row.Context), row.State})
		default:
			return unverified
		}
	}
	if h.checks > h.totalChecks || h.statuses > h.totalStatuses ||
		(h.pages.done && (h.checks != h.totalChecks || h.statuses != h.totalStatuses)) {
		return unverified
	}
	return nil
}
func (h Head) complete(excludeNative bool) bool {
	return !h.Failed && h.pages.done && (!excludeNative || !h.NativeUnknown)
}
func (h Head) qualifiedCounts(excludeNative bool) (running, pending, terminal, sp, st int, checksComplete, statusesComplete bool) {
	statusesComplete = h.complete(false)
	checksComplete = h.complete(excludeNative)
	if statusesComplete {
		sp, st = h.StatusPending, h.StatusTerminal
	}
	if checksComplete {
		running, pending, terminal = h.Running, h.Pending, h.Completed
		if excludeNative {
			running -= h.NativeRunning
			pending -= h.NativePending
			terminal -= h.NativeCompleted
		}
	}
	return
}

type RateEvidence struct {
	Cost, Limit, Remaining int
	ResetAt                time.Time
}

func (r RateEvidence) valid(now time.Time) bool {
	return r.Cost > 0 && r.Limit > 0 && r.Cost <= r.Limit && r.Remaining >= 0 && r.Remaining <= r.Limit && r.ResetAt.After(now)
}
func (r RateEvidence) reserveAvailable(now time.Time) bool {
	return r.valid(now) && r.Remaining > max(100, r.Limit/5)
}
func aliasRequestLowerBound(repositories, heads, continuations int, aliases int) int {
	if repositories < 0 || heads < 0 || continuations < 0 || aliases < 1 || aliases > 5 {
		return -1
	}
	ceil := func(n int) int { return (n + aliases - 1) / aliases }
	return ceil(repositories) + ceil(heads) + continuations
}
