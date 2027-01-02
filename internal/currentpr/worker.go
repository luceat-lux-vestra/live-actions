package currentpr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
)

// This source-shaped worker owns a single current API projection and never
// modifies the historical database. The network reader is deliberately
// injected: its owner must use the existing shared physical dispatch transport
// and authorized read-only GraphQL endpoint. No independent polling or mutation.
type BatchRequest struct {
	Query     string
	Variables map[string]any
	Aliases   []string
}
type HeaderRateEvidence struct {
	Limit, Remaining int
	ResetAt          time.Time
}

type BatchPage struct {
	Body []byte
	// The production HTTP adapter always requires a separate validated
	// GraphQL-category receipt. A missing receipt is not authority to
	// expand dispatch. Pure injected-reader fixtures can model body-only
	// observations without pretending to have observed HTTP headers.
	RequireRateHeader bool
	RateHeader        *HeaderRateEvidence
	// Existing wire's actual delegated count, including accepted redirects.
	ActualDispatches int
}
type BoundedReader func(ctx context.Context, request BatchRequest, wireRemaining int) (BatchPage, error)

var ErrSharedBackoff = errors.New("shared reconciliation transport stopped")
var ErrInvalidDispatchAccounting = errors.New("invalid physical dispatch accounting: whole shared turn unavailable")

const (
	maxAliases            = 5
	maxWireTurn           = 40
	maxBody               = 2 << 20
	maxHeads              = 256
	maxRepoSamples        = 128
	maxRepositoryEvidence = 2048
)

const inventoryFields = `id fullDatabaseId nameWithOwner
  pullRequests(states:[OPEN],orderBy:{field:CREATED_AT,direction:ASC},first:100,after:$AFTER){
    totalCount pageInfo{hasNextPage endCursor}
    nodes{number state headRefOid baseRepository{id fullDatabaseId} headRepository{id fullDatabaseId}}
  }`
const headFields = `id fullDatabaseId nameWithOwner
 object(oid:$SHA){
 __typename ... on Commit{oid repository{id fullDatabaseId}
 statusCheckRollup{commit{oid repository{id fullDatabaseId}} contexts(first:100,after:$AFTER){
 totalCount checkRunCount statusContextCount pageInfo{hasNextPage endCursor}
 nodes{__typename
 ... on CheckRun{id name status conclusion startedAt completedAt repository{id fullDatabaseId}
 checkSuite{repository{id fullDatabaseId} commit{oid repository{id fullDatabaseId}} app{id databaseId slug name}}}
 ... on StatusContext{id context state commit{oid repository{id fullDatabaseId}}}
 }}}}}`

type task struct {
	record database.CurrentPRRepository
	repo   *generation
	head   *Head
}

func buildReadOnlyBatch(tasks []task, heads bool) (BatchRequest, error) {
	if len(tasks) == 0 || len(tasks) > maxAliases {
		return BatchRequest{}, unverified
	}
	request := BatchRequest{Variables: map[string]any{}}
	var definitions, fields []string
	for i, t := range tasks {
		parts := strings.Split(t.record.Name, "/")
		if len(parts) != 2 || !validRepositoryName(t.record.Name) {
			return BatchRequest{}, unverified
		}
		suffix := fmt.Sprint(i)
		alias := "a" + suffix
		request.Aliases = append(request.Aliases, alias)
		definitions = append(definitions, "$owner"+suffix+":String!", "$name"+suffix+":String!", "$after"+suffix+":String")
		request.Variables["owner"+suffix] = parts[0]
		request.Variables["name"+suffix] = parts[1]
		cursor := t.repo.inventory.pages.next
		selection := inventoryFields
		if heads {
			if t.head == nil || !validSHA(t.head.SHA) {
				return BatchRequest{}, unverified
			}
			cursor = t.head.pages.next
			selection = strings.ReplaceAll(headFields, "$SHA", "$sha"+suffix)
			definitions = append(definitions, "$sha"+suffix+":GitObjectID!")
			request.Variables["sha"+suffix] = t.head.SHA
		}
		if cursor == "" {
			request.Variables["after"+suffix] = nil
		} else {
			request.Variables["after"+suffix] = cursor
		}
		selection = strings.ReplaceAll(selection, "$AFTER", "$after"+suffix)
		fields = append(fields, alias+":repository(owner:$owner"+suffix+",name:$name"+suffix+"){"+selection+"}")
	}
	request.Query = "query CurrentPRInventory(" + strings.Join(definitions, ",") + "){" + strings.Join(fields, " ") + " rateLimit{cost limit remaining resetAt}}"
	return request, nil
}

var segment = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)

func validRepositoryName(name string) bool {
	parts := strings.Split(name, "/")
	if len(parts) != 2 {
		return false
	}
	for _, p := range parts {
		if !segment.MatchString(p) || p == "." || p == ".." {
			return false
		}
	}
	return true
}

type generation struct {
	record            database.CurrentPRRepository
	started, finished time.Time
	inventory         Inventory
	heads             map[string]*Head
	inventoryDone     bool
}

func newGeneration(record database.CurrentPRRepository, now time.Time) *generation {
	repo := Repo{FullDatabaseID: BigID(record.ID), NameWithOwner: record.Name}
	return &generation{record: record, started: now, inventory: Inventory{Want: repo}, heads: map[string]*Head{}}
}
func (g *generation) setupHeads() {
	g.inventoryDone = true
	if g.inventory.Failed || len(g.inventory.Heads) > maxHeads {
		g.inventory.Failed = true
		return
	}
	for sha := range g.inventory.Heads {
		g.heads[sha] = &Head{Want: g.inventory.Want, SHA: sha}
	}
}
func (g *generation) completeWork() bool {
	if !g.inventoryDone {
		return false
	}
	for _, h := range g.heads {
		if !h.Failed && !h.pages.done {
			return false
		}
	}
	return true
}
func (g *generation) fresh(record database.CurrentPRRepository, now time.Time, ttl time.Duration) bool {
	return g.record == record && !g.started.IsZero() && !g.finished.Before(g.started) && !g.finished.After(now) && now.Sub(g.started) < ttl
}
func (g *generation) coverageComplete() bool {
	if !g.inventory.complete() {
		return false
	}
	for _, h := range g.heads {
		if !h.complete(true) {
			return false
		}
	}
	return true
}

type Worker struct {
	pending, finished map[int64]*generation
	// The finalized check and status lanes share immutable generations
	// when both were sampled together, but their publication eligibility
	// is independent. A contradiction cannot leave the affected lane
	// qualified while an unrelated HEAD/page is still being refreshed.
	finalizedStatuses map[int64]*generation
	// Ordinary dispatched refusals rotate their repositories behind other
	// eligible tasks, without retrying a request in the failed turn.
	refused             map[int64]bool
	cursor              int64
	rate                RateEvidence
	rateWindowAnchor    time.Time
	rateWindowDisputed  bool
	rateUnanchoredUntil time.Time
	rateTrusted         bool
	mixedRate           bool
	rateCostCeiling     int
}

func repoScope(inv database.CurrentPRRepositoryInventory) (map[int64]database.CurrentPRRepository, int, bool) {
	out := map[int64]database.CurrentPRRepository{}
	nameIDs := map[string]int64{}
	conflicts := map[int64]bool{}
	valid := !inv.Truncated && len(inv.UnboundNames) == 0 && len(inv.Repositories) > 0 && len(inv.Repositories) <= maxRepoSamples
	for _, r := range inv.Repositories {
		if len(out) >= maxRepoSamples {
			valid = false
			break
		}
		if r.ID <= 0 || r.CheckRevision < 0 || r.StatusRevision < 0 || !validRepositoryName(r.Name) {
			valid = false
			continue
		}
		if _, exists := out[r.ID]; exists {
			conflicts[r.ID] = true
			valid = false
		}
		key := strings.ToLower(r.Name)
		if prev, ok := nameIDs[key]; ok && prev != r.ID {
			conflicts[prev] = true
			conflicts[r.ID] = true
			valid = false
		}
		out[r.ID] = r
		nameIDs[key] = r.ID
	}
	for id := range conflicts {
		delete(out, id)
	}
	return out, len(inv.Repositories) - len(out) + len(inv.UnboundNames), valid
}
func (w *Worker) reconcileScope(repos map[int64]database.CurrentPRRepository, now time.Time, ttl time.Duration) {
	if w.pending == nil {
		w.pending = map[int64]*generation{}
		w.finished = map[int64]*generation{}
	}
	if w.finalizedStatuses == nil {
		w.finalizedStatuses = map[int64]*generation{}
	}
	for id, g := range w.pending {
		r, ok := repos[id]
		if !ok || r != g.record || now.Before(g.started) || now.Sub(g.started) >= ttl {
			delete(w.pending, id)
			delete(w.refused, id)
			w.cursor = id
		}
	}
	for id := range w.finished {
		if _, ok := repos[id]; !ok {
			delete(w.finished, id)
		}
	}
	for id, g := range w.finalizedStatuses {
		r, ok := repos[id]
		if !ok || !g.fresh(r, now, ttl) {
			delete(w.finalizedStatuses, id)
		}
	}
	for id := range w.refused {
		if _, ok := repos[id]; !ok {
			delete(w.refused, id)
		}
	}
}

func sortedIDs[T any](m map[int64]T) []int64 {
	ids := make([]int64, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}
func (w *Worker) selectTasks(repos map[int64]database.CurrentPRRepository, now time.Time, ttl time.Duration, limit int, done map[int64]bool) ([]task, bool) {
	tasks, heads := w.selectEligibleTasks(repos, now, ttl, limit, done)
	if len(tasks) > 0 || len(w.refused) == 0 {
		return tasks, heads
	}
	// Other available tasks have received their opportunity. Reset the
	// rotation before retrying a refused repository in a later sweep.
	w.refused = nil
	return w.selectEligibleTasks(repos, now, ttl, limit, done)
}

func (w *Worker) selectEligibleTasks(repos map[int64]database.CurrentPRRepository, now time.Time, ttl time.Duration, limit int, done map[int64]bool) ([]task, bool) {
	// Complete eligible HEAD work already discovered before opening more repositories.
	tasks := w.pendingHeadTasks(limit)
	if len(tasks) > 0 {
		return tasks, true
	}
	tasks = w.pendingInventoryTasks(limit)
	if len(tasks) == limit {
		return tasks, false
	}
	return w.newInventoryTasks(repos, now, ttl, limit, done, tasks), false
}

func (w *Worker) pendingHeadTasks(limit int) []task {
	tasks := []task{}
	for _, id := range sortedIDs(w.pending) {
		if w.refused[id] {
			continue
		}
		g := w.pending[id]
		for _, sha := range sortedHeadSHAs(g.heads) {
			h := g.heads[sha]
			if h.Failed || h.pages.done {
				continue
			}
			tasks = append(tasks, task{g.record, g, h})
			if len(tasks) == limit {
				return tasks
			}
		}
	}
	return tasks
}

func (w *Worker) pendingInventoryTasks(limit int) []task {
	tasks := []task{}
	for _, id := range sortedIDs(w.pending) {
		if w.refused[id] {
			continue
		}
		g := w.pending[id]
		if !g.inventoryDone {
			tasks = append(tasks, task{g.record, g, nil})
			if len(tasks) == limit {
				return tasks
			}
		}
	}
	return tasks
}

func sortedHeadSHAs(heads map[string]*Head) []string {
	shas := make([]string, 0, len(heads))
	for sha := range heads {
		shas = append(shas, sha)
	}
	sort.Strings(shas)
	return shas
}

func (w *Worker) roundRobinIDs(repos map[int64]database.CurrentPRRepository) []int64 {
	ids := sortedIDs(repos)
	// Round-robin starting after last completed/expired generation.
	rotate := sort.Search(len(ids), func(i int) bool { return ids[i] > w.cursor })
	if rotate < len(ids) {
		ids = append(append([]int64{}, ids[rotate:]...), ids[:rotate]...)
	}
	return ids
}

func (w *Worker) newInventoryTasks(repos map[int64]database.CurrentPRRepository, now time.Time, ttl time.Duration, limit int, done map[int64]bool, tasks []task) []task {
	ids := w.roundRobinIDs(repos)
	// Missing scope first, then proactive refresh with otherwise spare capacity.
	for phase := 0; phase < 2; phase++ {
		for _, id := range ids {
			if done[id] || w.pending[id] != nil || w.refused[id] {
				continue
			}
			g := w.finished[id]
			r := repos[id]
			fresh := g != nil && g.fresh(r, now, ttl)
			if phase == 0 && fresh {
				continue
			}
			if phase == 1 && (!fresh || !g.coverageComplete() || now.Sub(g.started) < ttl/2) {
				continue
			}
			g = newGeneration(r, now)
			w.pending[id] = g
			tasks = append(tasks, task{r, g, nil})
			if len(tasks) == limit {
				return tasks
			}
		}
		if len(tasks) > 0 {
			return tasks
		}
	}
	return tasks
}
func (g *generation) enforceEvidenceCap() {
	total := 0
	for _, h := range g.heads {
		total += len(h.nodeIDs)
	}
	if total > maxRepositoryEvidence {
		g.inventory.Failed = true
		g.heads = map[string]*Head{}
	}
}
func (g *generation) rejectRepeatedNodes() {
	owners := map[string]*Head{}
	for _, h := range g.heads {
		if h.Failed {
			continue
		}
		for id := range h.nodeIDs {
			if old := owners[id]; old != nil && old != h {
				old.Failed = true
				h.Failed = true
			} else {
				owners[id] = h
			}
		}
	}
}
func (w *Worker) finish(now time.Time, done map[int64]bool) {
	for _, id := range sortedIDs(w.pending) {
		g := w.pending[id]
		if g.completeWork() {
			g.rejectRepeatedNodes()
			g.finished = now
			// A newly finalized sample supersedes both prior lanes,
			// even when it is explicitly incomplete.
			w.finished[id] = g
			w.finalizedStatuses[id] = g
			delete(w.refused, id)
			delete(w.pending, id)
			w.cursor = id
			done[id] = true
		}
	}
}

func (w *Worker) observeRate(body []byte, now time.Time) bool {
	newRate, ok := readRateEvidence(body, now)
	if !ok {
		// Unusable evidence revokes expansion, but must not invent a new
		// low-water quota or overwrite an already established reserve.
		w.rateTrusted = false
		return false
	}
	return w.observeQualifiedRate(newRate, now)
}

// A normal HTTP response must admit both quota sources independently. Numeric
// observations can only tighten bounds. A missing or invalid receipt supplies
// no reset authority; contradictory typed receipts additionally dispute an
// existing window. Never alter the provider body or substitute REST quota.
func (w *Worker) observePageRate(page BatchPage, now time.Time) bool {
	if !page.RequireRateHeader {
		return w.observeRate(page.Body, now)
	}
	body, bodyOK := readRateEvidence(page.Body, now)
	header := page.RateHeader
	headerOK := validPageRateHeader(header, now)
	if !bodyOK && !headerOK {
		w.rateTrusted = false
		return false
	}
	if !bodyOK {
		// Header-only evidence can constrain quota, not establish cost or
		// expansion. Use the retained observed cost (or unit floor).
		w.retainUnqualifiedRate(RateEvidence{Cost: max(1, w.rateCostCeiling),
			Limit: header.Limit, Remaining: header.Remaining, ResetAt: header.ResetAt}, now, false)
		return false
	}
	if !headerOK {
		// Preserve the pre-existing body horizon dispute even when the
		// companion header is absent or unusable.
		w.retainUnqualifiedRate(body, now, body.ResetAt.After(now.Add(PrimaryResetHorizon)))
		return false
	}
	bound, agree := reconcilePageRatePair(body, *header, now)
	if !agree {
		w.retainUnqualifiedRate(bound, now, true)
		return false
	}
	return w.observeQualifiedRate(bound, now)
}

func validPageRateHeader(header *HeaderRateEvidence, now time.Time) bool {
	return header != nil && header.Limit > 0 && header.Remaining >= 0 &&
		header.Remaining <= header.Limit && header.ResetAt.After(now) &&
		!header.ResetAt.After(now.Add(PrimaryResetHorizon))
}

// ExhaustedHeaderReset grants only shared-stop extension, not dispatch
// authority. A missing/unreadable typed body leaves independently qualified
// header evidence usable; a contradictory typed pair cannot extend the stop.
func ExhaustedHeaderReset(header *HeaderRateEvidence, raw []byte, now time.Time) time.Time {
	if !validPageRateHeader(header, now) || header.Remaining != 0 {
		return time.Time{}
	}
	if body, ok := readRateEvidence(raw, now); ok {
		if _, agree := reconcilePageRatePair(body, *header, now); !agree {
			return time.Time{}
		}
	}
	return header.ResetAt
}

// Independently typed receipts can only tighten numeric bounds. Only an
// agreeing nearby reset pair can grant the worker a qualified anchor.
func reconcilePageRatePair(body RateEvidence, header HeaderRateEvidence, now time.Time) (RateEvidence, bool) {
	const resetSkew = time.Second
	agree := body.Limit == header.Limit &&
		!body.ResetAt.After(now.Add(PrimaryResetHorizon)) &&
		!body.ResetAt.Before(header.ResetAt.Add(-resetSkew)) &&
		!body.ResetAt.After(header.ResetAt.Add(resetSkew))
	body.Remaining = min(body.Remaining, header.Remaining)
	body.Limit = max(body.Limit, header.Limit)
	// The later of independently qualified nearby resets conservatively
	// delays rollover. Later responses still use the fixed window anchor.
	if agree && header.ResetAt.After(body.ResetAt) {
		body.ResetAt = header.ResetAt
	}
	return body, agree
}

func (w *Worker) retainUnqualifiedRate(next RateEvidence, now time.Time, disputed bool) {
	w.rateTrusted = false
	if w.rate.ResetAt.After(now) {
		w.mergeOverlappingRate(&next, false)
		w.rateWindowDisputed = w.rateWindowDisputed || disputed
		w.rate = next
		return
	}
	// Retain numeric evidence as an unanchored bound only. A repeat
	// must not prolong this bounded local hold or fabricate a provider reset.
	w.retainImplausibleRate(next, now)
}

func (w *Worker) observeQualifiedRate(newRate RateEvidence, now time.Time) bool {
	if newRate.ResetAt.After(now.Add(PrimaryResetHorizon)) {
		w.retainImplausibleRate(newRate, now)
		return false
	}
	qualified := w.matchesRateWindow(newRate.ResetAt)
	if !w.rate.ResetAt.After(now) && !qualified {
		// Only a distinct plausible reset after the prior qualified
		// window has elapsed may establish new point authority. When
		// the prior numeric evidence has no qualified anchor, carry its
		// conservative bounds into the first plausible actual window.
		if w.unanchoredRateLive(now) {
			w.mergeRateBounds(&newRate)
		} else {
			w.mixedRate = false
			w.rateCostCeiling = 0
		}
		w.rateWindowAnchor = newRate.ResetAt
		w.rateWindowDisputed = false
		w.rateUnanchoredUntil = time.Time{}
	} else {
		w.mergeOverlappingRate(&newRate, qualified)
		// A later matching observation does not disprove an earlier
		// contradictory reset. Keep the window disputed until rollover.
		w.rateWindowDisputed = w.rateWindowDisputed || !qualified
	}
	w.rateCostCeiling = max(w.rateCostCeiling, newRate.Cost)
	w.rate = newRate
	w.rateTrusted = !w.rateWindowDisputed && !w.mixedRate
	return w.rateTrusted && newRate.reserveAvailable(now)
}

// Without a qualified actual reset, retain typed numeric bounds only for a
// bounded local hold. Repetition cannot extend it or create a fake anchor.
func (w *Worker) unanchoredRateLive(now time.Time) bool {
	return w.rateWindowAnchor.IsZero() && w.rateUnanchoredUntil.After(now)
}

func (w *Worker) retainImplausibleRate(next RateEvidence, now time.Time) {
	w.rateTrusted = false
	if w.rate.ResetAt.After(now) {
		w.mergeOverlappingRate(&next, false)
		w.rateWindowDisputed = true
	} else {
		if w.unanchoredRateLive(now) {
			w.mergeRateBounds(&next)
		} else {
			w.mixedRate = false
			w.rateCostCeiling = next.Cost
			w.rateUnanchoredUntil = now.Add(PrimaryResetHorizon)
		}
		w.rateWindowAnchor = time.Time{}
		w.rateWindowDisputed = false
		next.ResetAt = time.Time{}
	}
	w.rate = next
}

func (w *Worker) matchesRateWindow(reset time.Time) bool {
	const resetSkew = time.Second
	return !w.rateWindowAnchor.IsZero() && !reset.Before(w.rateWindowAnchor.Add(-resetSkew)) &&
		!reset.After(w.rateWindowAnchor.Add(resetSkew))
}

// During an overlapping window, keep the first reset as a fixed anchor.
// A small timestamp discrepancy cannot reset the low-water quota, mixed
// limit latch or observed maximum cost. A larger discrepancy may tighten
// those bounds, but cannot extend the qualified expiry or enable expansion.
func (w *Worker) mergeOverlappingRate(next *RateEvidence, qualified bool) {
	w.mergeRateBounds(next)
	if !qualified || next.ResetAt.Before(w.rate.ResetAt) {
		next.ResetAt = w.rate.ResetAt
	}
}

func (w *Worker) mergeRateBounds(next *RateEvidence) {
	next.Remaining = min(next.Remaining, w.rate.Remaining)
	w.mixedRate = w.mixedRate || next.Limit != w.rate.Limit
	next.Limit = max(next.Limit, w.rate.Limit)
	w.rateCostCeiling = max(w.rateCostCeiling, next.Cost)
}

// Advance operates on one owner's single shared wire turn with caller-held
// age/cadence and read-only authority. The reader MUST enforce remaining
// physical dispatches before delegating, not discover a breach afterward.
// Reserve leaves existing history capacity for the caller. This worker has
// no independent HTTP client, credentials, or automatic polling loop.
func (w *Worker) Advance(ctx context.Context, inv database.CurrentPRRepositoryInventory, read BoundedReader, clock func() time.Time, ttl time.Duration, wireBudget, reserve int, receipts map[string]AppReceipt) (int, error) {
	if read == nil || clock == nil || ttl <= 0 || wireBudget < 0 || wireBudget > maxWireTurn || reserve < 0 || reserve > wireBudget {
		return 0, unverified
	}
	repos, _, _ := repoScope(inv)
	done := map[int64]bool{}
	used := 0
	for used < wireBudget-reserve {
		if ctx.Err() != nil {
			return used, ctx.Err()
		}
		now := clock().UTC()
		w.reconcileScope(repos, now, ttl)
		aliasLimit := w.aliasAllowance(now, used)
		if aliasLimit < 1 {
			return used, nil
		}
		tasks, heads := w.selectTasks(repos, now, ttl, aliasLimit, done)
		if len(tasks) == 0 {
			return used, nil
		}
		request, err := buildReadOnlyBatch(tasks, heads)
		if err != nil {
			w.rateTrusted = false
			return used, err
		}
		var qualified map[string]json.RawMessage
		var canContinue bool
		before := used
		used, qualified, canContinue, err = w.readQualifiedBatch(ctx, read, request, wireBudget, reserve, used, clock)
		if err != nil {
			w.rotateDispatchedOrdinaryRefusal(ctx, before, used, err, tasks)
			return used, err
		}
		w.applyQualifiedBatch(tasks, heads, request, qualified, receipts)
		w.finish(clock().UTC(), done)
		if !canContinue {
			return used, nil
		}
	}
	return used, nil
}

func (w *Worker) aliasAllowance(now time.Time, used int) int {
	liveRate := w.rate.valid(now)
	if liveRate || w.unanchoredRateLive(now) {
		available := w.rate.Remaining - max(100, w.rate.Limit/5)
		cost := max(1, w.rateCostCeiling)
		// A new turn must not grant even a cold alias if known live
		// point authority cannot cover its retained observed cost.
		if available < cost {
			return 0
		}
		if liveRate && w.rateTrusted {
			// Conservative planning allowance from actual sampled cost,
			// not a promise of future provider charging.
			return min(maxAliases, available/cost)
		}
	}
	// A cold, bounded single-alias query obtains rate evidence. No
	// subsequent query is allowed on missing or untrusted evidence.
	if used > 0 {
		return 0
	}
	return 1
}

// Refused responses cannot publish aliases or expand authority, but a real
// delegated response can still carry independently usable bounds. Never
// decode an oversized body, including one from an injected reader.
func (w *Worker) retainRefusedPageRate(page BatchPage, now time.Time) {
	if len(page.Body) > maxBody {
		page.Body = nil
	}
	if page.ActualDispatches > 0 && page.RequireRateHeader && page.RateHeader != nil {
		w.observePageRate(page, now)
	}
	w.rateTrusted = false
}

func (w *Worker) readQualifiedBatch(ctx context.Context, read BoundedReader, request BatchRequest, wireBudget, reserve, used int, clock func() time.Time) (int, map[string]json.RawMessage, bool, error) {
	remaining := wireBudget - reserve - used
	page, err := read(ctx, request, remaining)
	if page.ActualDispatches < 0 || page.ActualDispatches > remaining {
		// An impossible physical accounting report invalidates the whole
		// caller turn, even its reserved history capacity.
		w.rateTrusted = false
		return wireBudget, nil, false, ErrInvalidDispatchAccounting
	}
	used += page.ActualDispatches
	if err != nil || ctx.Err() != nil {
		// Any actual refusal can stop before data publication but must
		// retain independently qualified quota evidence. Refusal itself
		// still revokes expansion and never publishes alias data.
		w.retainRefusedPageRate(page, clock().UTC())
		if ctx.Err() != nil {
			return used, nil, false, ctx.Err()
		}
		// Refusal consumes actual dispatch but does not make an unfinished
		// alias a negative repository result.
		return used, nil, false, err
	}
	if page.ActualDispatches <= 0 {
		w.rateTrusted = false
		return wireBudget, nil, false, ErrInvalidDispatchAccounting
	}
	if len(page.Body) > maxBody {
		w.retainRefusedPageRate(page, clock().UTC())
		return used, nil, false, unverified
	}
	canContinue := w.observePageRate(page, clock().UTC())
	qualified, err := qualifiedAliases(page.Body, request.Aliases)
	if err != nil {
		w.rateTrusted = false
		return used, nil, false, err
	}
	return used, qualified, canContinue, nil
}

// rotateDispatchedOrdinaryRefusal keeps refusal classification and task
// rotation together. A shared stop, cancellation, impossible accounting or
// a request that was never delegated is not an ordinary repository refusal.
func (w *Worker) rotateDispatchedOrdinaryRefusal(ctx context.Context, before, used int, err error, tasks []task) {
	if !(used > before && ctx.Err() == nil && !errors.Is(err, ErrSharedBackoff) && !errors.Is(err, ErrInvalidDispatchAccounting)) {
		return
	}
	if w.refused == nil {
		w.refused = map[int64]bool{}
	}
	for _, t := range tasks {
		w.refused[t.record.ID] = true
	}
}

func (w *Worker) applyQualifiedBatch(tasks []task, heads bool, request BatchRequest, qualified map[string]json.RawMessage, receipts map[string]AppReceipt) {
	for i, t := range tasks {
		data := qualified[request.Aliases[i]]
		if heads {
			if len(data) == 0 {
				t.head.Failed = true
			} else {
				_ = t.head.add(data, t.head.pages.next, receipts)
			}
			t.repo.enforceEvidenceCap()
			w.invalidateFinalizedForHead(t)
			continue
		}
		if len(data) == 0 {
			t.repo.inventory.Failed = true
		} else {
			_ = t.repo.inventory.add(data, t.repo.inventory.pages.next)
		}
		if t.repo.inventory.Failed || t.repo.inventory.pages.done {
			t.repo.setupHeads()
		}
		w.invalidateFinalizedForInventory(t)
	}
}

// Invalidate only the affected prior publications, never mutate a finalized
// generation that may already be read by an API caller. The next immutable
// View publishes the removal at the bounded turn boundary even when another
// HEAD or page is still unfinished. Whole-request refusal supplies no new
// source observation, so it does not reach either invalidation helper.
func (w *Worker) invalidateFinalizedForInventory(t task) {
	id := t.record.ID
	if previous := w.finished[id]; previous != nil && conflictsWithInventory(previous.inventory, t.repo.inventory) {
		delete(w.finished, id)
	}
	if previous := w.finalizedStatuses[id]; previous != nil && conflictsWithInventory(previous.inventory, t.repo.inventory) {
		delete(w.finalizedStatuses, id)
	}
}

func (w *Worker) invalidateFinalizedForHead(t task) {
	id := t.record.ID
	if previous := w.finished[id]; previous != nil &&
		(t.repo.inventory.Failed || conflictsWithCheckHead(previous.heads[t.head.SHA], t.head)) {
		delete(w.finished, id)
	}
	if previous := w.finalizedStatuses[id]; previous != nil &&
		(t.repo.inventory.Failed || conflictsWithStatusHead(previous.heads[t.head.SHA], t.head)) {
		delete(w.finalizedStatuses, id)
	}
}

// A qualified new total or association invalidates an older sample before
// the new generation is finalized. A complete new list must also retain all
// old associations. Unknown fork membership invalidates rather than infers scope.
func conflictsWithInventory(old, current Inventory) bool {
	if current.Failed || current.UnknownAssociations > 0 || !current.Want.exact(old.Want) ||
		(current.pages.started && old.pages.started && current.pages.total != old.pages.total) {
		return true
	}
	for sha, numbers := range current.Heads {
		prior := old.Heads[sha]
		for _, number := range numbers {
			found := false
			for _, n := range prior {
				if n == number {
					found = true
					break
				}
			}
			if !found {
				return true
			}
		}
	}
	return current.complete() && len(current.Numbers) != len(old.Numbers)
}

// A newly accepted check total or row differing from the prior exact HEAD
// invalidates only the check lane. Invalid HEAD evidence affects both lanes.
func conflictsWithCheckHead(old, current *Head) bool {
	if old == nil || current.Failed || !current.Want.exact(old.Want) ||
		current.totalChecks != old.totalChecks {
		return true
	}
	prior := map[string]CheckSample{}
	for _, row := range old.Rows {
		prior[row.NodeID] = row
	}
	for _, row := range current.Rows {
		if previous, ok := prior[row.NodeID]; !ok || previous != row {
			return true
		}
	}
	return current.pages.done && len(current.Rows) != len(old.Rows)
}

// The accepted HEAD count is evidence even on a check-only first page.
// Every observed status must agree with the prior exact HEAD sample; an
// invalid HEAD or newly observed disagreement cannot leave an old qualified
// zero (or old pending count) visible while other pages remain unfinished.
func conflictsWithStatusHead(old, current *Head) bool {
	if old == nil || current.Failed || !current.Want.exact(old.Want) ||
		current.totalStatuses != old.totalStatuses {
		return true
	}
	prior := map[string]StatusSample{}
	for _, row := range old.StatusRows {
		prior[row.NodeID] = row
	}
	for _, row := range current.StatusRows {
		if previous, ok := prior[row.NodeID]; !ok || previous != row {
			return true
		}
	}
	for context := range current.contexts {
		if !old.contexts[context] {
			return true
		}
	}
	return current.pages.done && len(current.StatusRows) != len(old.StatusRows)
}

func (g *generation) statusesComplete() bool {
	if !g.inventory.complete() {
		return false
	}
	for _, h := range g.heads {
		if !h.complete(false) {
			return false
		}
	}
	return true
}

// ResetOwnership discards ownership-dependent check evidence and in-flight
// generations. Independently complete immutable status samples remain at
// their original revision and age until superseded, contradicted, or expired.
func (w *Worker) ResetOwnership() {
	for id, g := range w.finalizedStatuses {
		if !g.statusesComplete() {
			delete(w.finalizedStatuses, id)
		}
	}
	w.pending, w.finished, w.refused = nil, nil, nil
	w.cursor = 0
}

// View copies maps of finalized immutable generations. Later worker
// activity never mutates a published generation. Readers compare each lane
// sample to fresh admitted inventory revision and its original age.
type View struct {
	finished map[int64]*generation
	statuses map[int64]*generation
}

func (w *Worker) View() *View {
	finished := map[int64]*generation{}
	statuses := map[int64]*generation{}
	for id, g := range w.finalizedStatuses {
		statuses[id] = g
	}
	for id, g := range w.finished {
		finished[id] = g
	}
	return &View{finished: finished, statuses: statuses}
}

type Coverage struct {
	Running             int        `json:"running"`
	Pending             int        `json:"pending"`
	Terminal            int        `json:"terminal"`
	Repositories        int        `json:"repositories"`
	FreshRepositories   int        `json:"fresh_repositories"`
	UnknownRepositories int        `json:"unknown_repositories"`
	Heads               int        `json:"known_heads"`
	FreshHeads          int        `json:"fresh_heads"`
	TimingUnavailable   int        `json:"timing_unavailable"`
	Complete            bool       `json:"complete"`
	Truncated           bool       `json:"truncated"`
	Oldest              *time.Time `json:"oldest_sample"`
}
type CheckPreview struct {
	RepositoryID int64  `json:"repository_id,string"`
	Repository   string `json:"repository"`
	HeadSHA      string `json:"head_sha"`
	PRNumbers    []int  `json:"pr_numbers"`
	NodeID       string `json:"node_id"`
	Name         string `json:"name"`
	AppID        int64  `json:"app_id,string"`
	Provider     string `json:"provider"`
	Status       string `json:"status"`
}
type ProviderOption struct {
	ID    int64  `json:"id,string"`
	Label string `json:"label"`
}
type RepositoryOption struct {
	ID    int64  `json:"id,string"`
	Label string `json:"label"`
}
type StatusPreview struct {
	RepositoryID int64  `json:"repository_id,string"`
	Repository   string `json:"repository"`
	HeadSHA      string `json:"head_sha"`
	NodeID       string `json:"node_id"`
	Context      string `json:"context"`
	State        string `json:"state"`
}
type Summary struct {
	Checks              Coverage           `json:"checks"`
	Statuses            Coverage           `json:"commit_statuses"`
	Active              []CheckPreview     `json:"active_checks"`
	PendingStatuses     []StatusPreview    `json:"pending_statuses"`
	Providers           []ProviderOption   `json:"providers"`
	RepositoryOptions   []RepositoryOption `json:"repository_options"`
	AppOwnershipCurrent bool               `json:"app_ownership_current"`
}

const previewLimit = 25
const providerOptionLimit = 500

func (w *Worker) Summary(inv database.CurrentPRRepositoryInventory, now time.Time, ttl time.Duration, excludeNative bool) Summary {
	return w.View().Summary(inv, now, ttl, 0, 0, excludeNative, true)
}
func (v *View) Summary(inv database.CurrentPRRepositoryInventory, now time.Time, ttl time.Duration, repoID, appID int64, excludeNative, appOwnershipCurrent bool) Summary {
	repos, cov, options := summaryScope(inv, repoID)
	s := Summary{Checks: cov, Statuses: cov, Active: []CheckPreview{}, PendingStatuses: []StatusPreview{}, Providers: []ProviderOption{}, RepositoryOptions: options, AppOwnershipCurrent: appOwnershipCurrent}
	opts := map[int64]string{}
	for _, id := range sortedIDs(repos) {
		r := repos[id]
		var checks, statuses *generation
		if v != nil {
			checks, statuses = v.finished[id], v.statuses[id]
		}
		if checks == nil || !checks.fresh(r, now, ttl) {
			s.Checks.Complete = false
			s.Checks.UnknownRepositories++
		} else {
			s.appendRepositoryChecks(r, checks, appID, excludeNative, appOwnershipCurrent, opts)
		}
		if statuses == nil || !statuses.fresh(r, now, ttl) {
			s.Statuses.Complete = false
			s.Statuses.UnknownRepositories++
		} else {
			s.appendRepositoryStatuses(r, statuses)
		}
	}
	if !appOwnershipCurrent {
		s.Checks.Complete = false
	}
	for _, id := range sortedIDs(opts) {
		if len(s.Providers) >= providerOptionLimit {
			break
		}
		s.Providers = append(s.Providers, ProviderOption{id, opts[id]})
	}
	return s
}

func summaryScope(inv database.CurrentPRRepositoryInventory, repoID int64) (map[int64]database.CurrentPRRepository, Coverage, []RepositoryOption) {
	repos, unknown, valid := repoScope(inv)
	// Numeric options come from the entire admitted identity scope, not
	// historical check runs or the currently selected repository/app.
	options := make([]RepositoryOption, 0, len(repos))
	for _, id := range sortedIDs(repos) {
		options = append(options, RepositoryOption{id, repos[id].Name})
	}
	count := len(inv.Repositories) + len(inv.UnboundNames)
	truncated := inv.Truncated
	if repoID > 0 {
		r, ok := repos[repoID]
		repos = map[int64]database.CurrentPRRepository{}
		if ok {
			repos[repoID] = r
			unknown = 0
		} else {
			unknown = 1
		}
		count = 1
		valid = ok
		truncated = false
	}
	return repos, Coverage{Repositories: count, UnknownRepositories: unknown, Complete: valid, Truncated: truncated}, options
}

func (s *Summary) appendRepositoryChecks(r database.CurrentPRRepository, g *generation, appID int64, excludeNative, appOwnershipCurrent bool, opts map[int64]string) {
	ok := g.inventory.complete() && appOwnershipCurrent
	for _, sha := range sortedHeadSHAs(g.heads) {
		s.Checks.Heads++
		qualified := s.appendCheckSummary(r, sha, g, g.heads[sha], appID, excludeNative, appOwnershipCurrent, opts)
		ok = ok && qualified
	}
	update(&s.Checks, ok, g.started)
}

func (s *Summary) appendRepositoryStatuses(r database.CurrentPRRepository, g *generation) {
	ok := g.inventory.complete()
	for _, sha := range sortedHeadSHAs(g.heads) {
		s.Statuses.Heads++
		qualified := s.appendStatusSummary(r, sha, g.heads[sha])
		ok = ok && qualified
	}
	update(&s.Statuses, ok, g.started)
}

// Selection preserves provider options from the qualified source, even
// when an unknown native owner makes the selected check scope unverified.
func selectCheckRows(h *Head, appID int64, excludeNative bool, opts map[int64]string) ([]CheckSample, bool) {
	selected := []CheckSample{}
	ok := true
	for _, row := range h.Rows {
		if excludeNative && row.NativeUnknown && (appID == 0 || appID == row.AppID) {
			ok = false
		}
		if !row.NativeUnknown || !excludeNative {
			if _, exists := opts[row.AppID]; !exists {
				opts[row.AppID] = row.Provider
			}
		}
		if (appID == 0 || appID == row.AppID) && (!excludeNative || !row.Native) {
			selected = append(selected, row)
		}
	}
	return selected, ok
}

// Do not let absent presentation metadata defeat the wire contract. The
// sampled name (and its contradiction comparison) remains unchanged; only
// the active preview gets an explicit label when no name is displayable.
func checkPreviewName(name string) string {
	if strings.TrimSpace(name) == "" {
		return "Check name unavailable"
	}
	return name
}

func (s *Summary) appendCheckSummary(r database.CurrentPRRepository, sha string, g *generation, h *Head, appID int64, excludeNative, appOwnershipCurrent bool, opts map[int64]string) bool {
	if !h.complete(false) || !appOwnershipCurrent {
		return false
	}
	selected, ok := selectCheckRows(h, appID, excludeNative, opts)
	if !ok {
		return false
	}
	s.Checks.FreshHeads++
	for _, row := range selected {
		if row.TimingUnavailable {
			s.Checks.TimingUnavailable++
		}
		switch row.Status {
		case "IN_PROGRESS":
			s.Checks.Running++
		case "COMPLETED":
			s.Checks.Terminal++
		default:
			s.Checks.Pending++
		}
		if row.Status != "COMPLETED" && len(s.Active) < previewLimit {
			numbers := append([]int(nil), g.inventory.Heads[sha]...)
			sort.Ints(numbers)
			s.Active = append(s.Active, CheckPreview{r.ID, r.Name, sha, numbers, row.NodeID, checkPreviewName(row.Name), row.AppID, row.Provider, row.Status})
		}
	}
	return true
}

func (s *Summary) appendStatusSummary(r database.CurrentPRRepository, sha string, h *Head) bool {
	if !h.complete(false) {
		return false
	}
	s.Statuses.FreshHeads++
	for _, row := range h.StatusRows {
		if row.State == "PENDING" {
			s.Statuses.Pending++
			if len(s.PendingStatuses) < previewLimit {
				s.PendingStatuses = append(s.PendingStatuses, StatusPreview{r.ID, r.Name, sha, row.NodeID, row.Context, row.State})
			}
		} else {
			s.Statuses.Terminal++
		}
	}
	return true
}

func update(c *Coverage, ok bool, oldest time.Time) {
	if c.Oldest == nil || oldest.Before(*c.Oldest) {
		sample := oldest
		c.Oldest = &sample
	}
	if ok {
		c.FreshRepositories++
	} else {
		c.Complete = false
		c.UnknownRepositories++
	}
}
