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
	if s == "" || len(s) > 256 || !utf8.ValidString(s) ||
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

// CICompletionClockPolicy identifies the source provenance mode explicitly.
// Unknown policy values are refused; only native receipts permit clock lead.
type CICompletionClockPolicy uint8

const (
	CIClockStrict CICompletionClockPolicy = iota
	CIClockNativeReceipt
)

// ClockPolicy derives timestamp tolerance from the explicit source mode.
func (o CICompletionOptions) ClockPolicy() CICompletionClockPolicy {
	if o.NativeReceiptOnly {
		return CIClockNativeReceipt
	}
	return CIClockStrict
}

type ciProjectionStatus uint8

const (
	ciProjectionRejected ciProjectionStatus = iota
	ciProjectionAccepted
	ciProjectionProviderClockLead
)

// CICompletionExpiry validates the event clocks at native projection and
// private signing. The explicitly native receipt policy permits at most
// three seconds of provider clock lead; the optional provider-attested policy
// retains strict ordering. Never rewrite either timestamp or extend freshness
// beyond five minutes from the earlier completion and receipt timestamp.
func CICompletionExpiry(completed, received, activated, now time.Time, policy CICompletionClockPolicy) (time.Time, bool) {
	expiry, status := evaluateCICompletionClocks(completed, received, activated, now, policy)
	return expiry, status == ciProjectionAccepted
}

func ciClockInActivationWindow(completed, received, activated, now time.Time) bool {
	return !completed.IsZero() && !received.IsZero() && !activated.IsZero() && !now.IsZero() &&
		!completed.Before(activated) && !received.Before(activated) && !received.After(now)
}

func ciClockLeadStatus(completed, received time.Time, policy CICompletionClockPolicy) ciProjectionStatus {
	switch policy {
	case CIClockStrict:
		if completed.After(received) {
			return ciProjectionRejected
		}
	case CIClockNativeReceipt:
		if completed.After(received.Add(ciNativeProviderClockSkew)) {
			return ciProjectionProviderClockLead
		}
	default:
		return ciProjectionRejected
	}
	return ciProjectionAccepted
}

func evaluateCICompletionClocks(completed, received, activated, now time.Time, policy CICompletionClockPolicy) (time.Time, ciProjectionStatus) {
	var zero time.Time
	if !ciClockInActivationWindow(completed, received, activated, now) {
		return zero, ciProjectionRejected
	}
	base := completed
	if received.Before(base) {
		base = received
	}
	expiry := base.Add(ciCompletionAge)
	if !now.Before(expiry) || expiry.Year() > 9999 {
		return zero, ciProjectionRejected
	}
	if status := ciClockLeadStatus(completed, received, policy); status != ciProjectionAccepted {
		return zero, status
	}
	return expiry, ciProjectionAccepted
}

// ciRepositoryIdentity checks the canonical repository name, bare name and
// positive ID before any role or timing observation.
func ciRepositoryIdentity(repo map[string]json.RawMessage, owner string) (string, string, bool) {
	repository := ciString(repo["full_name"])
	if len(repository) > 200 || !ciRepoRE.MatchString(repository) || !strings.HasPrefix(repository, owner+"/") {
		return "", "", false
	}
	bare := strings.TrimPrefix(repository, owner+"/")
	if bare == "." || bare == ".." || ciString(repo["name"]) != bare {
		return "", "", false
	}
	repositoryID := ciDecimal(repo["id"])
	return repository, repositoryID, repositoryID != ""
}

// ciRunIdentity checks numeric identity and any nested repository evidence.
func ciRunIdentity(run map[string]json.RawMessage, repository, repositoryID string) (string, string, bool) {
	runID, attempt := ciDecimal(run["id"]), ciDecimal(run["run_attempt"])
	if runID == "" || attempt == "" {
		return "", "", false
	}
	if nested, present := run["repository"]; present {
		r, ok := ciObject(nested)
		if !ok || ciDecimal(r["id"]) != repositoryID || ciString(r["full_name"]) != repository {
			return "", "", false
		}
	}
	return runID, attempt, true
}

func ciWorkflowMetadata(run map[string]json.RawMessage) (string, string, string, time.Time, bool) {
	workflowName, head, conclusion := ciString(run["name"]), ciString(run["head_sha"]), ciString(run["conclusion"])
	if ciString(run["status"]) != "completed" || !validCIName(workflowName) || !ciSHA.MatchString(head) || !validCIConclusion(conclusion) {
		return "", "", "", time.Time{}, false
	}
	completed, ok := ciStamp(ciString(run["updated_at"]))
	return workflowName, head, conclusion, completed, ok
}

// ciCompletionObjects rejects invalid JSON and nonterminal actions before the
// identity and lifecycle projection.
func ciCompletionObjects(raw []byte, owner string) (map[string]json.RawMessage, map[string]json.RawMessage, bool) {
	if len(raw) == 0 || !utf8.Valid(raw) || !ciOwnerRE.MatchString(owner) {
		return nil, nil, false
	}
	root, ok := ciObject(raw)
	if !ok || ciString(root["action"]) != "completed" {
		return nil, nil, false
	}
	repo, ok := ciObject(root["repository"])
	if !ok {
		return nil, nil, false
	}
	run, ok := ciObject(root["workflow_run"])
	return repo, run, ok
}

// ciCompletionIdentity projects only validated repository, run and workflow
// identity; timing remains a separate gate.
func ciCompletionIdentity(raw []byte, owner string) (CICompletionCandidate, time.Time, bool) {
	var zero CICompletionCandidate
	repo, run, ok := ciCompletionObjects(raw, owner)
	if !ok {
		return zero, time.Time{}, false
	}
	repository, repositoryID, ok := ciRepositoryIdentity(repo, owner)
	if !ok {
		return zero, time.Time{}, false
	}
	runID, attempt, ok := ciRunIdentity(run, repository, repositoryID)
	if !ok {
		return zero, time.Time{}, false
	}
	workflowName, head, conclusion, completed, ok := ciWorkflowMetadata(run)
	if !ok {
		return zero, time.Time{}, false
	}
	return CICompletionCandidate{RepositoryID: repositoryID, Repository: repository,
		RunID: runID, Attempt: attempt, WorkflowName: workflowName, Head: head, Conclusion: conclusion}, completed, true
}

// ciCompletionProjection keeps only the stable repository ID for the
// distinct pre-reservation clock-lead refusal. It never yields a candidate
// authority unless every identity and timing gate passed.
func ciCompletionProjection(raw []byte, owner string, activated, received, now time.Time, policy CICompletionClockPolicy) (CICompletionCandidate, ciProjectionStatus) {
	var zero CICompletionCandidate
	c, completed, ok := ciCompletionIdentity(raw, owner)
	if !ok {
		return zero, ciProjectionRejected
	}
	// Provider stamps are canonical integral milliseconds. Flooring receipt
	// to canonical milliseconds cannot exclude an actual <=3s provider lead:
	// an integral-ms completed stamp and integral-ms inclusive limit preserve
	// the same boundary. The original receipt remains exact in native storage.
	received = received.UTC().Truncate(time.Millisecond)
	now = now.UTC().Truncate(time.Millisecond)
	activated = activated.UTC()
	expiry, status := evaluateCICompletionClocks(completed, received, activated, now, policy)
	if status != ciProjectionAccepted {
		return CICompletionCandidate{RepositoryID: c.RepositoryID}, status
	}
	key, _ := json.Marshal([]string{c.RepositoryID, c.RunID, c.Attempt})
	sum := sha256.Sum256(append([]byte("EP-CI-COMPLETION-V1\n"), key...))
	c.Tag = hex.EncodeToString(sum[:])
	c.CompletedAt, c.ReceivedAt = completed.UTC().Format(ciCompletionTimeLayout), received.Format(ciCompletionTimeLayout)
	c.ValidUntil = expiry.UTC().Format(ciCompletionTimeLayout)
	c.URL = "https://github.com/" + c.Repository + "/actions/runs/" + c.RunID
	return c, ciProjectionAccepted
}

// projectCICompletion is evaluated at the first persisted processing attempt;
// only a complete accepted projection may be compared with a reserved marker.
func projectCICompletion(raw []byte, owner string, activated, received, now time.Time, policy CICompletionClockPolicy) (CICompletionCandidate, bool) {
	c, status := ciCompletionProjection(raw, owner, activated, received, now, policy)
	if status != ciProjectionAccepted {
		return CICompletionCandidate{}, false
	}
	return c, true
}

// These are a finite vocabulary of process-local operational observations,
// never identifiers, raw errors, adapter output or webhook content.
const (
	ciObsReserved            = "reserved"
	ciObsPendingCapacity     = "pending_capacity"
	ciObsDuplicate           = "duplicate"
	ciObsMalformedDelivery   = "malformed_delivery"
	ciObsAmbiguousHeaders    = "ambiguous_headers"
	ciObsProviderClockLead   = "provider_clock_lead_exceeded"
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

// Source identity and activation are common to every receipt mode.
func validCICompletionSourceIdentity(opts CICompletionOptions, now func() time.Time) bool {
	return now != nil && ciOwnerRE.MatchString(opts.Owner) && !opts.ActivatedAt.IsZero() &&
		opts.ActivatedAt.UnixMilli() >= 0 && !opts.ActivatedAt.After(now())
}

// A receipt mode controls its proof adapter; a canary controls whether a
// delivery adapter is required. These two contracts must agree.
func validCICompletionSourceMode(opts CICompletionOptions) bool {
	if opts.NativeReceiptOnly {
		if opts.RequireProviderReceipt || opts.ProveLiveDelivery != nil {
			return false
		}
	} else if opts.ProveLiveDelivery == nil {
		return false
	}
	nativeCanary := opts.NativeReceiptOnly && opts.CanaryRepositoryID != ""
	if nativeCanary {
		if opts.Deliver != nil {
			return false
		}
	} else if opts.Deliver == nil {
		return false
	}
	return opts.CanaryRepositoryID == "" ||
		((opts.RequireProviderReceipt || opts.NativeReceiptOnly) && ciDigits.MatchString(opts.CanaryRepositoryID))
}

func newCICompletionDispatcher(opts CICompletionOptions, now func() time.Time) (*ciCompletionDispatcher, error) {
	if !validCICompletionSourceIdentity(opts, now) || !validCICompletionSourceMode(opts) {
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

// canPrepareEvent checks source provenance boundaries before projection.
func (d *ciCompletionDispatcher) canPrepareEvent(event *models.OrderedEvent, generation ciIngressGeneration, request *ciHTTPAttempt) bool {
	return !(d.options.RequireProviderReceipt && request == nil) &&
		generation.allowed && event.EventType == "workflow_run" && event.Sequence.DeliveryID != "" &&
		!(d.options.NativeReceiptOnly && request != nil)
}

// observeClockRefusal is called with the dispatcher lock held and after the
// recovery epoch and target-specific one-shot gates. It records only a fixed
// pre-reservation observation, never reserves or cleans up an unrelated marker.
func (d *ciCompletionDispatcher) observeClockRefusal(projection ciProjectionStatus, generation ciIngressGeneration, id string) {
	if projection == ciProjectionProviderClockLead && d.options.NativeReceiptOnly &&
		!generation.ambiguousNativeHeaders && ciDeliveryGUID.MatchString(id) {
		// This counts attempts, not a successful admission or unique run.
		// Do not observe malformed/ambiguous headers or consume a canary.
		d.observe(ciObsProviderClockLead)
	}
}

func (d *ciCompletionDispatcher) canaryAllows(c CICompletionCandidate) bool {
	return d.options.CanaryRepositoryID == "" || (!d.canaryConsumed && c.RepositoryID == d.options.CanaryRepositoryID)
}

func (d *ciCompletionDispatcher) acceptsNativeHeaders(generation ciIngressGeneration, id string) bool {
	if !d.options.NativeReceiptOnly {
		return true
	}
	// Count only a fresh, strictly projected eligible completion, before
	// any optional reservation. Header values are never observed or logged.
	if generation.ambiguousNativeHeaders {
		d.observe(ciObsAmbiguousHeaders)
		return false
	}
	if !ciDeliveryGUID.MatchString(id) {
		d.observe(ciObsMalformedDelivery)
		return false
	}
	return true
}

// mayReserve is called with the dispatcher lock held. Preserve expiry cleanup,
// canary target, native header controls, capacity and dedup ordering.
func (d *ciCompletionDispatcher) mayReserve(c CICompletionCandidate, projection ciProjectionStatus, generation ciIngressGeneration, id string, now time.Time) bool {
	if d.paused || d.ctx.Err() != nil || d.epoch != generation.epoch {
		return false
	}
	if projection != ciProjectionAccepted {
		if d.canaryAllows(c) {
			d.observeClockRefusal(projection, generation, id)
		}
		return false
	}
	for key, a := range d.pending {
		if !now.Before(a.expiry) {
			delete(d.pending, key)
			d.recordTerminal(a, ciObsInvalidated)
		}
	}
	if !d.canaryAllows(c) || !d.acceptsNativeHeaders(generation, id) {
		return false
	}
	if len(d.pending) >= ciCompletionPendingCap {
		d.observe(ciObsPendingCapacity)
		return false
	}
	if d.pending[id] != nil {
		d.observe(ciObsDuplicate)
		return false
	}
	return true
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
	if !d.canPrepareEvent(event, generation, request) {
		return nil
	}
	now := d.now()
	c, projection := ciCompletionProjection(event.RawPayload, d.options.Owner, d.options.ActivatedAt, event.Sequence.ReceivedAt, now, d.options.ClockPolicy())
	if projection == ciProjectionRejected {
		return nil
	}
	id := event.Sequence.DeliveryID
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.mayReserve(c, projection, generation, id, now) {
		return nil
	}
	expiry, _ := ciStamp(c.ValidUntil)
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
	c, ok := projectCICompletion(event.RawPayload, d.options.Owner, d.options.ActivatedAt, event.Sequence.ReceivedAt, now, d.options.ClockPolicy())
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
	switch {
	case d.options.NativeReceiptOnly:
		d.dispatchNative(a)
	case d.options.RequireProviderReceipt:
		d.dispatchProvider(a)
	default:
		d.dispatchDirect(a)
	}
}

// Every adapter budget is capped by the immutable admission deadline.
func (d *ciCompletionDispatcher) admissionContext(a *ciAdmission, budget time.Duration) (context.Context, context.CancelFunc) {
	deadline := time.Now().Add(budget)
	if a.expiry.Before(deadline) {
		deadline = a.expiry
	}
	return context.WithDeadline(d.ctx, deadline)
}

func (d *ciCompletionDispatcher) dispatchNative(a *ciAdmission) {
	// This branch is reachable only after AdmissionNew, the first exact
	// process-local marker, tracked terminal commit and MarkEventProcessed.
	// An authentic fresh redelivery never previously admitted is not
	// distinguishable from an original delivery; dedupe protects the run.
	if d.options.CanaryRepositoryID != "" {
		d.recordTerminal(a, ciObsNativeValidated)
		return
	}
	ctx, cancel := d.admissionContext(a, ciCompletionNativeBudget)
	defer cancel()
	if ctx.Err() != nil || !d.stillEligible(a) {
		d.recordTerminal(a, ciObsInvalidated)
		return
	}
	d.deliver(ctx, a)
}

func (d *ciCompletionDispatcher) dispatchProvider(a *ciAdmission) {
	// Native DB/HTTP lifecycles do not wait on this optional worker. Only
	// the actual response writer releases the correlation; wait briefly
	// for provider delivery recording, then one bounded proof (no polling)
	// and separate send budget. Unknown/lagged proofs drop rather than retry.
	if a.httpAttempt == nil {
		d.recordTerminal(a, ciObsIdentityMismatch)
		return
	}
	ctx, cancel := d.admissionContext(a, 20*time.Second)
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
}

func (d *ciCompletionDispatcher) dispatchDirect(a *ciAdmission) {
	ctx, cancel := d.admissionContext(a, ciCompletionAdapterBudget)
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
