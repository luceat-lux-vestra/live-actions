package handlers

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/metrics"
)

const (
	ciCompletionAge           = 5 * time.Minute
	ciNativeProviderClockSkew = 3 * time.Second
	ciCompletionPendingCap    = 256
	ciCompletionQueueCap      = 64
	ciCompletionDedupCap      = 1024
	ciCompletionAdapterBudget = 2 * time.Second
	ciCompletionNativeBudget  = 20 * time.Second
	ciCompletionTimeLayout    = "2006-01-02T15:04:05.000Z"
)

var (
	ciOwnerRE      = regexp.MustCompile("^[A-Za-z0-9-]{1,39}$")
	ciRepoRE       = regexp.MustCompile("^[A-Za-z0-9-]+/[A-Za-z0-9_.-]+$")
	ciSHA          = regexp.MustCompile("^[a-f0-9]{40}$")
	ciDigits       = regexp.MustCompile("^[1-9][0-9]{0,18}$")
	ciDeliveryGUID = regexp.MustCompile("^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$")
	ciClock        = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{3})?Z$`)
)

// CICompletionCandidate is the narrow private event contract; it contains no
// raw event, arbitrary URL, branch/title, credentials or notification settings.
// The receiver still independently verifies current portfolio membership.
type CICompletionCandidate struct {
	Tag          string `json:"tag"`
	RepositoryID string `json:"repositoryId"`
	Repository   string `json:"repository"`
	RunID        string `json:"runId"`
	Attempt      string `json:"attempt"`
	WorkflowName string `json:"workflowName"`
	Head         string `json:"head"`
	Conclusion   string `json:"conclusion"`
	CompletedAt  string `json:"completedAt"`
	ReceivedAt   string `json:"receivedAt"`
	ValidUntil   string `json:"validUntil"`
	URL          string `json:"url"`
}

// CICompletionOrigin is exposed only to the injected trusted provenance check,
// not to the receiver or the notification payload. The check must attest the
// original live delivery (not merely a valid signature or an absent receipt).
const CIReceiptHeader = "X-Live-Actions-CI-Receipt"

// A response correlation is opaque, random and per HTTP attempt. It is not
// authorization by itself; only the provider's recorded original response can
// corroborate it. Never include it in browser/push payloads or logs.
type ciHTTPAttempt struct {
	hookID, nonce string
	responseReady chan struct{}
}

func newCIHTTPAttempt(hookID string) *ciHTTPAttempt {
	if !ciDigits.MatchString(hookID) {
		return nil
	}
	id, err := strconv.ParseInt(hookID, 10, 64)
	if err != nil || id <= 0 {
		return nil
	}
	var bytes [32]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return nil
	}
	return &ciHTTPAttempt{hookID: hookID, nonce: base64.RawURLEncoding.EncodeToString(bytes[:]), responseReady: make(chan struct{})}
}

type CICompletionOrigin struct {
	DeliveryID   string
	HookID       string
	ReceiptNonce string
	Candidate    CICompletionCandidate
}

// CICompletionOptions remains off unless the server loads explicit private
// configuration or a trusted caller constructs the optional source. Native
// receipt mode explicitly trusts fresh, first-admitted HMAC-authenticated
// completions with a committed native terminal mutation and final durable
// receipt; it does not assert original (non-redelivered) provider delivery.
// Provider-attested mode is a separate explicit stronger provenance policy.
// A failed/uncertain adapter never changes native intake or its receipt.
// Native canary has no sink at all; normal modes use a bounded private sink.
type CICompletionOptions struct {
	Owner                  string
	ActivatedAt            time.Time
	RequireProviderReceipt bool
	NativeReceiptOnly      bool
	// CanaryRepositoryID confines a one-admission no-send attestation run.
	// Empty means normal dynamic portfolio selection at the receiver.
	CanaryRepositoryID string
	ProveLiveDelivery  func(context.Context, CICompletionOrigin) bool
	Deliver            func(context.Context, CICompletionCandidate) error
}

func validCIName(s string) bool {
	if len(s) == 0 || len(s) > 256 || !utf8.ValidString(s) ||
		utf8.RuneCountInString(s) > 128 || strings.TrimSpace(s) != s {
		return false
	}
	for _, r := range s {
		// Reject the JSON decoder's replacement for invalid UTF-16 as well.
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) || unicode.Is(unicode.Cs, r) || r == unicode.ReplacementChar {
			return false
		}
	}
	return true
}

func validCIConclusion(s string) bool {
	switch s {
	case "action_required", "cancelled", "failure", "neutral", "success", "skipped", "stale", "timed_out", "startup_failure":
		return true
	default:
		return false
	}
}

func ciStamp(s string) (time.Time, bool) {
	if !ciClock.MatchString(s) {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil || t.UnixMilli() < 0 {
		return time.Time{}, false
	}
	canonical := t.UTC().Format(ciCompletionTimeLayout)
	return t, canonical == s || strings.Replace(canonical, ".000Z", "Z", 1) == s
}

func ciDecimal(raw json.RawMessage) string {
	// GitHub provider IDs are integers. Also accept canonical decimal strings
	// for nested identity comparison; the native decoder must still accept
	// the actual event before a committed candidate can exist.
	var n json.Number
	if len(raw) == 0 || json.Unmarshal(raw, &n) != nil {
		return ""
	}
	s := n.String()
	if !ciDigits.MatchString(s) {
		return ""
	}
	if value, err := strconv.ParseInt(s, 10, 64); err != nil || value <= 0 {
		return ""
	}
	return s
}

func ciString(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) != nil {
		return ""
	}
	return s
}

// Inspect only the three relevant objects, rejecting ambiguous duplicate
// (including case-folded) names at these boundaries. Extra provider fields
// remain ignored; native ingestion continues to use its unchanged decoder.
func ciObject(raw json.RawMessage) (map[string]json.RawMessage, bool) {
	d := json.NewDecoder(bytes.NewReader(raw))
	first, err := d.Token()
	if err != nil || first != json.Delim('{') {
		return nil, false
	}
	out := make(map[string]json.RawMessage)
	seen := make(map[string]bool)
	for d.More() {
		token, err := d.Token()
		key, ok := token.(string)
		if err != nil || !ok || seen[strings.ToLower(key)] {
			return nil, false
		}
		// Provider field names are ASCII. Go's native JSON struct decoder
		// matches some Unicode SimpleFold aliases (e.g. long-s), which
		// must not produce a different native identity from this projection.
		for _, c := range key {
			if c > unicode.MaxASCII {
				return nil, false
			}
		}
		seen[strings.ToLower(key)] = true
		var value json.RawMessage
		if d.Decode(&value) != nil {
			return nil, false
		}
		out[key] = value
	}
	last, err := d.Token()
	if err != nil || last != json.Delim('}') {
		return nil, false
	}
	if _, err = d.Token(); err != io.EOF {
		return nil, false
	}
	return out, true
}

// CICompletionExpiry validates the event clocks at native projection and
// private signing. A genuine GitHub completion can be stamped slightly ahead
// of the receiving device (provider second precision and device clock skew).
// The explicitly native receipt path permits at most three seconds; the
// optional provider-attested path retains its previous strict ordering. Never
// rewrite either timestamp or extend freshness beyond five minutes from the
// earlier of provider completion and actual receipt.
func CICompletionExpiry(completed, received, activated, now time.Time, nativeClock bool) (time.Time, bool) {
	var zero time.Time
	if completed.IsZero() || received.IsZero() || activated.IsZero() || now.IsZero() {
		return zero, false
	}
	maxSkew := time.Duration(0)
	if nativeClock {
		maxSkew = ciNativeProviderClockSkew
	}
	if completed.Before(activated) || received.Before(activated) || completed.After(received.Add(maxSkew)) || received.After(now) {
		return zero, false
	}
	base := completed
	if received.Before(base) {
		base = received
	}
	expiry := base.Add(ciCompletionAge)
	if !now.Before(expiry) || expiry.Year() > 9999 {
		return zero, false
	}
	return expiry, true
}

// The narrow projection is evaluated both at admission and at the first
// persisted processing attempt; it is not by itself authority to notify.
func projectCICompletion(raw []byte, owner string, activated, received, now time.Time, nativeClock bool) (CICompletionCandidate, bool) {
	var zero CICompletionCandidate
	if len(raw) == 0 || !utf8.Valid(raw) || !ciOwnerRE.MatchString(owner) ||
		activated.IsZero() || received.IsZero() || now.IsZero() {
		return zero, false
	}
	root, ok := ciObject(raw)
	if !ok || ciString(root["action"]) != "completed" {
		return zero, false
	}
	repo, ok := ciObject(root["repository"])
	if !ok {
		return zero, false
	}
	run, ok := ciObject(root["workflow_run"])
	if !ok {
		return zero, false
	}
	repository := ciString(repo["full_name"])
	if len(repository) > 200 || !ciRepoRE.MatchString(repository) || !strings.HasPrefix(repository, owner+"/") {
		return zero, false
	}
	bare := strings.TrimPrefix(repository, owner+"/")
	if bare == "." || bare == ".." || ciString(repo["name"]) != bare {
		return zero, false
	}
	repositoryID, runID, attempt := ciDecimal(repo["id"]), ciDecimal(run["id"]), ciDecimal(run["run_attempt"])
	if repositoryID == "" || runID == "" || attempt == "" {
		return zero, false
	}
	if nested, present := run["repository"]; present {
		r, ok := ciObject(nested)
		if !ok || ciDecimal(r["id"]) != repositoryID || ciString(r["full_name"]) != repository {
			return zero, false
		}
	}
	workflowName, head, conclusion := ciString(run["name"]), ciString(run["head_sha"]), ciString(run["conclusion"])
	if ciString(run["status"]) != "completed" || !validCIName(workflowName) || !ciSHA.MatchString(head) || !validCIConclusion(conclusion) {
		return zero, false
	}
	completed, ok := ciStamp(ciString(run["updated_at"]))
	if !ok {
		return zero, false
	}
	received = received.UTC().Truncate(time.Millisecond)
	now = now.UTC().Truncate(time.Millisecond)
	activated = activated.UTC()
	expiry, ok := CICompletionExpiry(completed, received, activated, now, nativeClock)
	if !ok {
		return zero, false
	}
	key, _ := json.Marshal([]string{repositoryID, runID, attempt})
	sum := sha256.Sum256(append([]byte("EP-CI-COMPLETION-V1\n"), key...))
	return CICompletionCandidate{Tag: hex.EncodeToString(sum[:]), RepositoryID: repositoryID, Repository: repository,
		RunID: runID, Attempt: attempt, WorkflowName: workflowName, Head: head, Conclusion: conclusion,
		CompletedAt: completed.UTC().Format(ciCompletionTimeLayout), ReceivedAt: received.Format(ciCompletionTimeLayout),
		ValidUntil: expiry.UTC().Format(ciCompletionTimeLayout), URL: "https://github.com/" + repository + "/actions/runs/" + runID}, true
}

// These are a finite vocabulary of process-local operational observations,
// never identifiers, raw errors, adapter output or webhook content.
const (
	ciObsReserved            = "reserved"
	ciObsPendingCapacity     = "pending_capacity"
	ciObsDuplicate           = "duplicate"
	ciObsMalformedDelivery   = "malformed_delivery"
	ciObsAmbiguousHeaders    = "ambiguous_headers"
	ciObsAdmissionFailed     = "admission_failed"
	ciObsNotNew              = "not_new_admission"
	ciObsProvisionalRace     = "provisional_race"
	ciObsInvalidated         = "invalidated_or_expired"
	ciObsIdentityMismatch    = "identity_mismatch"
	ciObsNativeError         = "native_error"
	ciObsReceiptError        = "receipt_error"
	ciObsNoTerminal          = "no_new_terminal_mutation"
	ciObsClaimCapacity       = "claim_capacity"
	ciObsQueueFull           = "queue_full"
	ciObsResponseTimeout     = "response_timeout"
	ciObsProofRefused        = "proof_refused"
	ciObsDeliveryError       = "handoff_error"
	ciObsAdapterPanic        = "adapter_panic"
	ciObsAttestationProved   = "attestation_proved"
	ciObsNativeValidated     = "native_receipt_validated"
	ciObsHandoffAcknowledged = "handoff_acknowledged"
)

type ciAdmission struct {
	origin      CICompletionOrigin
	received    time.Time
	expiry      time.Time
	epoch       uint64
	httpAttempt *ciHTTPAttempt
	ready       bool
	enqueued    bool // protected by dispatcher.mu; never retry this marker
	terminal    sync.Once
}

type ciCompletionDispatcher struct {
	options        CICompletionOptions
	now            func() time.Time
	ctx            context.Context
	cancel         context.CancelFunc
	done           chan struct{}
	mu             sync.Mutex
	pending        map[string]*ciAdmission
	claimed        map[string]time.Time
	epoch          uint64
	paused         bool
	canaryConsumed bool
	canaryTerminal sync.Once // process-local one-admission status, no identity retention
	queue          chan *ciAdmission
}

func newCICompletionDispatcher(opts CICompletionOptions, now func() time.Time) (*ciCompletionDispatcher, error) {
	nativeCanary := opts.NativeReceiptOnly && opts.CanaryRepositoryID != ""
	if now == nil || !ciOwnerRE.MatchString(opts.Owner) || opts.ActivatedAt.IsZero() || opts.ActivatedAt.UnixMilli() < 0 ||
		opts.ActivatedAt.After(now()) ||
		(opts.NativeReceiptOnly && (opts.RequireProviderReceipt || opts.ProveLiveDelivery != nil)) ||
		(!opts.NativeReceiptOnly && opts.ProveLiveDelivery == nil) ||
		(nativeCanary && opts.Deliver != nil) || (!nativeCanary && opts.Deliver == nil) ||
		(opts.CanaryRepositoryID != "" && ((!opts.RequireProviderReceipt && !opts.NativeReceiptOnly) || !ciDigits.MatchString(opts.CanaryRepositoryID))) {
		return nil, errors.New("incomplete CI completion source options")
	}
	ctx, cancel := context.WithCancel(context.Background())
	d := &ciCompletionDispatcher{options: opts, now: now, ctx: ctx, cancel: cancel, done: make(chan struct{}),
		pending: make(map[string]*ciAdmission), claimed: make(map[string]time.Time), queue: make(chan *ciAdmission, ciCompletionQueueCap)}
	go d.worker()
	return d, nil
}

func (d *ciCompletionDispatcher) observe(outcome string) {
	mode := "enabled"
	if d.options.CanaryRepositoryID != "" {
		mode = "attest"
	}
	if d.options.NativeReceiptOnly {
		mode = "native_" + mode
	}
	metrics.GetRegistry().CICompletionObservationsTotal.WithLabelValues(mode, outcome).Inc()
}

// An accepted potential marker contributes one reservation plus at most one
// terminal observation, even if finish/claim/recovery race. No adapter callback
// is invoked by the diagnostic path.
func (d *ciCompletionDispatcher) recordTerminal(a *ciAdmission, outcome string) {
	if a == nil {
		return
	}
	a.terminal.Do(func() {
		if d.options.CanaryRepositoryID != "" {
			d.canaryTerminal.Do(func() { d.observe(outcome) })
		} else {
			d.observe(outcome)
		}
	})
}

func (d *ciCompletionDispatcher) setRecoveryMode(paused bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.paused != paused {
		d.paused = paused
		d.epoch++
		for _, a := range d.pending {
			d.recordTerminal(a, ciObsInvalidated)
		}
		clear(d.pending)
	}
}

func (d *ciCompletionDispatcher) stop() {
	d.setRecoveryMode(true)
	d.cancel()
	// A consumed canary that never reached provider proof is explicitly
	// inconclusive on stop, even if its marker was already in the worker.
	d.mu.Lock()
	consumed := d.canaryConsumed
	d.mu.Unlock()
	if consumed {
		d.canaryTerminal.Do(func() { d.observe(ciObsInvalidated) })
	}
}

type ciIngressGeneration struct {
	epoch                  uint64
	allowed                bool
	ambiguousNativeHeaders bool
}

func (d *ciCompletionDispatcher) ingressGeneration() ciIngressGeneration {
	d.mu.Lock()
	defer d.mu.Unlock()
	return ciIngressGeneration{epoch: d.epoch, allowed: !d.paused && d.ctx.Err() == nil}
}

// Prepare a provisional in-process marker BEFORE admission. If the periodic
// worker sees the committed DB row before the result callback, it consumes
// this provisional marker without notifying. A recovery-mode transition also
// invalidates the captured ingress generation. Finishing must never resurrect
// a marker already consumed by any first attempt. Fresh duplicate admissions
// never replace an existing marker or revive an old/pending receipt.
func (d *ciCompletionDispatcher) prepare(event *models.OrderedEvent, generation ciIngressGeneration, attempts ...*ciHTTPAttempt) *ciAdmission {
	var request *ciHTTPAttempt
	if len(attempts) == 1 {
		request = attempts[0]
	}
	if d.options.RequireProviderReceipt && request == nil {
		return nil
	}
	if !generation.allowed || event.EventType != "workflow_run" || event.Sequence.DeliveryID == "" ||
		(d.options.NativeReceiptOnly && request != nil) {
		return nil
	}
	now := d.now()
	c, ok := projectCICompletion(event.RawPayload, d.options.Owner, d.options.ActivatedAt, event.Sequence.ReceivedAt, now, d.options.NativeReceiptOnly)
	if !ok {
		return nil
	}
	expiry, _ := ciStamp(c.ValidUntil)
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.paused || d.ctx.Err() != nil || d.epoch != generation.epoch {
		return nil
	}
	for key, a := range d.pending {
		if !now.Before(a.expiry) {
			delete(d.pending, key)
			d.recordTerminal(a, ciObsInvalidated)
		}
	}
	id := event.Sequence.DeliveryID
	if d.options.CanaryRepositoryID != "" && (d.canaryConsumed || c.RepositoryID != d.options.CanaryRepositoryID) {
		return nil
	}
	if d.options.NativeReceiptOnly {
		// Count only a fresh, strictly projected eligible completion, before
		// any optional reservation. Header values are never observed or logged.
		if generation.ambiguousNativeHeaders {
			d.observe(ciObsAmbiguousHeaders)
			return nil
		}
		if !ciDeliveryGUID.MatchString(id) {
			d.observe(ciObsMalformedDelivery)
			return nil
		}
	}
	if len(d.pending) >= ciCompletionPendingCap {
		d.observe(ciObsPendingCapacity)
		return nil
	}
	if d.pending[id] != nil {
		d.observe(ciObsDuplicate)
		return nil
	}
	a := &ciAdmission{origin: CICompletionOrigin{DeliveryID: id, Candidate: c}, received: event.Sequence.ReceivedAt, expiry: expiry, epoch: d.epoch, httpAttempt: request}
	if request != nil {
		a.origin.HookID = request.hookID
		a.origin.ReceiptNonce = request.nonce
	}
	if d.options.CanaryRepositoryID != "" {
		d.canaryConsumed = true
	}
	d.pending[id] = a
	d.observe(ciObsReserved)
	return a
}

func (d *ciCompletionDispatcher) finish(a *ciAdmission, outcome database.AdmissionOutcome, err error) {
	if a == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	id := a.origin.DeliveryID
	if d.pending[id] != a {
		return
	}
	if err != nil || outcome != database.AdmissionNew || d.paused || d.ctx.Err() != nil || a.epoch != d.epoch {
		delete(d.pending, id)
		switch {
		case err != nil:
			d.recordTerminal(a, ciObsAdmissionFailed)
		case outcome != database.AdmissionNew:
			d.recordTerminal(a, ciObsNotNew)
		default:
			d.recordTerminal(a, ciObsInvalidated)
		}
		return
	}
	a.ready = true
}

// Always consume the first attempted marker, even on a later native rollback
// or receipt-finalization failure. Old startup/retry/legacy/direct processing
// has no eligible marker. Validate exact durable sequence and raw projection.
func (d *ciCompletionDispatcher) claim(event *models.OrderedEvent) *ciAdmission {
	if event.EventType != "workflow_run" || !event.Persisted {
		return nil
	}
	d.mu.Lock()
	a := d.pending[event.Sequence.DeliveryID]
	delete(d.pending, event.Sequence.DeliveryID)
	provisional := a != nil && !a.ready
	eligible := a != nil && a.ready && a.epoch == d.epoch && !d.paused && d.ctx.Err() == nil
	d.mu.Unlock()
	if a == nil {
		return nil
	}
	if !eligible {
		if provisional {
			d.recordTerminal(a, ciObsProvisionalRace)
		} else {
			d.recordTerminal(a, ciObsInvalidated)
		}
		return nil
	}
	if !event.Sequence.ReceivedAt.Equal(a.received) {
		d.recordTerminal(a, ciObsIdentityMismatch)
		return nil
	}
	now := d.now()
	if !now.Before(a.expiry) {
		d.recordTerminal(a, ciObsInvalidated)
		return nil
	}
	c, ok := projectCICompletion(event.RawPayload, d.options.Owner, d.options.ActivatedAt, event.Sequence.ReceivedAt, now, d.options.NativeReceiptOnly)
	if !ok || c != a.origin.Candidate {
		d.recordTerminal(a, ciObsIdentityMismatch)
		return nil
	}
	return a
}

func (d *ciCompletionDispatcher) enqueue(a *ciAdmission) {
	if a == nil {
		return
	}
	now := d.now()
	d.mu.Lock()
	defer d.mu.Unlock()
	if a.enqueued {
		return
	} // same marker cannot change its actual queued outcome
	if d.paused || d.ctx.Err() != nil || d.epoch != a.epoch || !now.Before(a.expiry) {
		d.recordTerminal(a, ciObsInvalidated)
		return
	}
	for key, expiry := range d.claimed {
		if !now.Before(expiry) {
			delete(d.claimed, key)
		}
	}
	tag := a.origin.Candidate.Tag
	if _, ok := d.claimed[tag]; ok {
		d.recordTerminal(a, ciObsDuplicate)
		return
	}
	if len(d.claimed) >= ciCompletionDedupCap {
		d.recordTerminal(a, ciObsClaimCapacity)
		return
	}
	// Do not evict another unexpired claim or retry this one on a full queue.
	d.claimed[tag] = a.expiry
	a.enqueued = true
	select {
	case d.queue <- a:
	default:
		d.recordTerminal(a, ciObsQueueFull)
	}
}

func (d *ciCompletionDispatcher) stillEligible(a *ciAdmission) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return !d.paused && a.epoch == d.epoch && d.ctx.Err() == nil && d.now().Before(a.expiry)
}

func (d *ciCompletionDispatcher) worker() {
	defer close(d.done)
	// On stop, observe remaining finite queued claims, never attempting them.
	defer func() {
		for {
			select {
			case a := <-d.queue:
				d.recordTerminal(a, ciObsInvalidated)
			default:
				return
			}
		}
	}()
	for {
		select {
		case <-d.ctx.Done():
			return
		case a := <-d.queue:
			d.dispatch(a)
		}
	}
}

func (d *ciCompletionDispatcher) dispatch(a *ciAdmission) {
	// An optional local adapter failure/panic cannot terminate native work.
	defer func() {
		if recover() != nil {
			d.recordTerminal(a, ciObsAdapterPanic)
		}
	}()
	if !d.stillEligible(a) {
		d.recordTerminal(a, ciObsInvalidated)
		return
	}
	if d.options.NativeReceiptOnly {
		// This branch is reachable only after AdmissionNew, the first exact
		// process-local marker, tracked terminal commit and MarkEventProcessed.
		// An authentic fresh redelivery never previously admitted is not
		// distinguishable from an original delivery; dedupe protects the run.
		if d.options.CanaryRepositoryID != "" {
			d.recordTerminal(a, ciObsNativeValidated)
			return
		}
		deadline := time.Now().Add(ciCompletionNativeBudget)
		if a.expiry.Before(deadline) {
			deadline = a.expiry
		}
		ctx, cancel := context.WithDeadline(d.ctx, deadline)
		defer cancel()
		if ctx.Err() != nil || !d.stillEligible(a) {
			d.recordTerminal(a, ciObsInvalidated)
			return
		}
		d.deliver(ctx, a)
		return
	}
	if d.options.RequireProviderReceipt {
		// Native DB/HTTP lifecycles do not wait on this optional worker. Only
		// the actual response writer releases the correlation; wait briefly
		// for provider delivery recording, then one bounded proof (no polling)
		// and separate send budget. Unknown/lagged proofs drop rather than retry.
		if a.httpAttempt == nil {
			d.recordTerminal(a, ciObsIdentityMismatch)
			return
		}
		deadline := time.Now().Add(20 * time.Second)
		if a.expiry.Before(deadline) {
			deadline = a.expiry
		}
		ctx, cancel := context.WithDeadline(d.ctx, deadline)
		defer cancel()
		responseWait := time.NewTimer(2 * time.Second)
		defer responseWait.Stop()
		select {
		case <-a.httpAttempt.responseReady:
		case <-responseWait.C:
			d.recordTerminal(a, ciObsResponseTimeout)
			return
		case <-ctx.Done():
			d.recordTerminal(a, ciObsInvalidated)
			return
		}
		delay := time.NewTimer(2 * time.Second)
		defer delay.Stop()
		select {
		case <-delay.C:
		case <-ctx.Done():
			d.recordTerminal(a, ciObsInvalidated)
			return
		}
		if !d.stillEligible(a) {
			d.recordTerminal(a, ciObsInvalidated)
			return
		}
		proofCtx, stopProof := context.WithTimeout(ctx, 4*time.Second)
		proven := d.options.ProveLiveDelivery(proofCtx, a.origin) && proofCtx.Err() == nil
		stopProof()
		if !proven {
			d.recordTerminal(a, ciObsProofRefused)
			return
		}
		if ctx.Err() != nil || !d.stillEligible(a) {
			d.recordTerminal(a, ciObsInvalidated)
			return
		}
		d.deliver(ctx, a)
		return
	}
	deadline := time.Now().Add(ciCompletionAdapterBudget)
	if a.expiry.Before(deadline) {
		deadline = a.expiry
	}
	ctx, cancel := context.WithDeadline(d.ctx, deadline)
	defer cancel()
	if ctx.Err() != nil {
		d.recordTerminal(a, ciObsInvalidated)
		return
	}
	if !d.options.ProveLiveDelivery(ctx, a.origin) {
		d.recordTerminal(a, ciObsProofRefused)
		return
	}
	if ctx.Err() != nil || !d.stillEligible(a) {
		d.recordTerminal(a, ciObsInvalidated)
		return
	}
	d.deliver(ctx, a)
}

func (d *ciCompletionDispatcher) deliver(ctx context.Context, a *ciAdmission) {
	if err := d.options.Deliver(ctx, a.origin.Candidate); err != nil {
		d.recordTerminal(a, ciObsDeliveryError)
		return
	}
	if d.options.CanaryRepositoryID != "" {
		d.recordTerminal(a, ciObsAttestationProved)
	} else {
		// Acknowledged handoff is not delivery to a subscriber, nor proof of
		// receiver membership/acceptance. The receiver owns those outcomes.
		d.recordTerminal(a, ciObsHandoffAcknowledged)
	}
}
