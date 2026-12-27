# Optional CI completion source (private integration boundary)

CI completion notification emission is **off by default**. The normal server
constructs its existing webhook handler unless the operator explicitly supplies
`CI_COMPLETION_CONFIG_FILE` pointing to a valid private configuration file.
Missing or invalid configuration leaves native ingestion enabled and CI
notifications off. No credential, destination, signing key or repository list
is built in. The optional constructor requires an explicit github.com source,
owner, activation instant, explicit provenance policy and (except the native
no-send canary) bounded sink.
The private receiver must independently check current authoritative portfolio
membership by exact numeric repository ID and full name.

## Modes and deployment gates

**Normal operation uses the native receipt policy; no GitHub Webhooks API
credential, endpoint, response nonce or delivery-history read is used.**

- **`native-attest` (no-send validation):** exact single numeric repository
  identity, owner and activation instant. No webhook API credential/endpoint,
  signing key, audience or socket is allowed. It reserves at most one potential
  fresh matching admission and observes a successful tracked terminal commit
  plus finalized native receipt as `native_receipt_validated`. There is no
  delivery sink at all. Other terminal outcomes are inconclusive; no automatic
  repeat, synthetic event or historical redelivery is performed.
- **`native-enabled`:** only after operational approval and successful native
  no-send validation, accept fresh first-admitted HMAC-authenticated completion
  evidence from the same native path and hand off the signed bounded candidate
  using a separately provisioned Ed25519 signing key, configured HTTPS audience,
  and private local Unix-domain socket named `ep-ci.sock`. Provider credential,
  webhook endpoint, and canary repository setting are forbidden. No GitHub
  delivery-history API request occurs. Current EP Project enrollment, persistent
  deduplication and subscriber delivery are the receiver's responsibilities.

The preexisting provider-attested modes **`attest` / `enabled`** remain separate
explicit stronger-provenance options for independently approved investigations
that require proof of original (non-redelivered) provider delivery. Unlike
normal native mode, they require a dedicated repository Webhooks read credential
and HTTPS webhook endpoint; their response nonce and one bounded provider proof
remain unchanged. The `attest` mode reserves one exact repository and uses a
no-send sink; `enabled` requires the private signer, audience and socket.
Neither mode is a fallback when native configuration is missing or invalid.

The configuration, credential and signing key are read only from canonical
absolute private owner-only files, with a private parent and bounded reads;
there are no secret values in the repository or examples. Qualify the separately
governed receiver, verify deployment-level metrics restriction and explicitly
authorize production deployment/activation. Only the optional provider-attested
policy needs the dedicated repository Webhooks read credential (including
Metadata read), actual original response header proof and supported repository
hook. Missing, mismatched or unsupported hooks fail closed without organization
API fallback. Native mode does not consume or read that credential. Ordinary
webhook intake is unchanged. The private source
implementation is supported on Linux (including Android) and macOS. On other
platforms such as Windows, native server builds remain available but optional
CI source configuration is refused before reading credentials.

## Admission and emission

1. Only the private path from existing successful HTTP HMAC verification can
   prepare a completion marker. Native mode additionally requires one canonical
   delivery GUID and one event/delivery header; ambiguous transport metadata
   suppresses only the optional notification. Direct and relay `Ingest` calls, jobs,
   reconciliation, and prior durable or legacy backlog do not qualify.
2. Parse exact raw `workflow_run` action/status `completed`, explicit positive
   integer identity, attempt, native conclusion, workflow name (not display
   title), head SHA, repository full name and stable ID. The raw bare repository
   name must agree with the native domain projection; nested identity, if
   present, must agree. Unknown or ambiguous metadata suppresses only the
   notification, not ordinary ingest.
3. Require both native completion observation (`updated_at`) and trusted
   admission receive time to be at or after activation, with receipt no later
   than current time. For native source mode only, a provider completion may
   lead the local receipt by at most three seconds (provider timestamp
   precision and device clock skew); provider-attested mode remains strictly
   completion <= receipt. Preserve both exact canonical timestamp projections
   and use the earlier timestamp plus five minutes as the exclusive expiry.
   Never extend freshness with clock tolerance. Recovery-mode transitions
   invalidate the ingress generation and queued markers.
4. Create one bounded process-local provisional marker before the durable
   transaction; only an actual new admission can mark it ready. Consume it on
   the first persisted processing attempt. A worker racing a still-provisional
   marker intentionally suppresses the notification, never resurrecting a
   consumed marker. Startup replay, native failure, terminal-receipt failure,
   pending duplicates, and retries cannot gain authority from this marker.
5. The database returns a typed actual native mutation proof. Require a
   successful tracked commit, a genuinely newly terminal lifecycle mutation
   for a known positive attempt (not metadata-only enrichment), and successful
   existing `MarkEventProcessed` receipt finalization. Ordinary domain writes,
   receipt state transitions, refresh and SSE semantics remain in place.
6. Native mode emits no custom response header and does not wait for provider
   acknowledgement recording. Only provider-attested mode binds a random nonce
   to its 202 response and verifies the provider recording before handoff.
7. A single asynchronous finite process-local queue dispatches only typed
   candidates. Native no-send records local terminal validation with no sink.
   Native-enabled requires a receiver supporting the same bounded native clock
   policy; deploy that backward-compatible receiver **before** enabling the
   matching source revision. Older strict receivers can refuse a bounded-lead
   frame; never rewrite timestamps or retry an already admitted completion to
   recover an optional alert. Roll back the source before reverting the receiver.
   Native-enabled has a bounded 20-second handoff (also capped by event expiry),
   without delivery-history lookup. In provider-attested mode the adapter
   instead checks the exact active hook, original non-redelivery 202 completion
   and nonce with bounded read-only GitHub requests. Stop on expiry, recovery,
   capacity, refusal or adapter failure. There is no scheduled polling or retry.
   The receiver independently verifies current membership and freshness and
   owns the persistent completion claim.

The normalized candidate has exactly the private receiver's 12 fields:
`tag`, `repositoryId`, `repository`, `runId`, `attempt`, `workflowName`,
`head`, `conclusion`, `completedAt`, `receivedAt`, `validUntil`, `url`.
IDs are canonical decimal strings, not JavaScript numbers. The tag is
SHA-256 of `EP-CI-COMPLETION-V1\n` followed by JSON array of repository ID,
run ID, attempt strings. Timestamps use UTC millisecond strings; the URL is
derived from the validated github.com repository and run ID. No raw event,
untrusted URL, display title, branch, payload, delivery ID, or credentials
are sent to the receiver sink.

## Important limitations

An inbound GitHub HMAC-authenticated webhook does **not** establish whether a
recent never-admitted completion was initially delivered or manually redelivered.
The HMAC authenticates the raw body, not the transport headers. The normal
native policy intentionally means **first-admitted authentic completion**, not
original delivery: a genuine completion missed earlier and redelivered within
five minutes can produce one truthful completion alert if not already
processed and outside recovery mode. Previously processed, stale, older-attempt,
replayed backlog and nonterminal evidence cannot generate an alert. A signed
run/attempt identity and receiver persistent claim prevent duplicates. Explicit
recovery pause is mandatory for intentional redelivery/recovery; expiry and
dedupe are not equivalent to original-delivery attestation. Only the optional
provider-attested policy can establish that stronger distinction, and requires
an approved real provider recorded nonce canary. Handoff acknowledgement is
not subscriber delivery.

This is deliberately best-effort, at-most-once source emission, not a durable
outbox. A race, restart, process crash, queue overflow, missing metadata or
uncertain adapter result can lose an alert; native durable processing never
depends on that alert. Recovery pause invalidates queued work, but cannot
undo an already-started adapter attempt. Adapters must honor cancellation;
a misbehaving blocked adapter stalls only the bounded optional worker, not
the webhook handler. The default server has no worker or adapter.

## Bounded operational evidence

The optional source exposes the process-local Prometheus counter
`live_actions_ci_completion_observations_total` with fixed `mode` (`native_attest`,
`native_enabled`, `attest` or `enabled`) and finite `outcome` labels only. `reserved` means a potential
marker was admitted to the optional source, not proof or native success.
A marker contributes at most one terminal outcome (e.g. `not_new_admission`,
`provisional_race`, `invalidated_or_expired`, `no_new_terminal_mutation`,
`native_error`, `receipt_error`, `queue_full`, `response_timeout`,
`proof_refused`, `adapter_panic`, `handoff_error`, `attestation_proved`,
`native_receipt_validated`, or `handoff_acknowledged`); pre-reservation capacity and duplicate refusals are
also counted. Native-mode `provider_clock_lead_exceeded` is a pre-reservation suppression
observation for otherwise eligible, authenticated, canonically identified
completions with provider clock lead above the bound. It is not a unique run
count, successful admission or delivery receipt. Native-mode `malformed_delivery` and `ambiguous_headers` are
fixed pre-reservation refusal categories for HMAC-authenticated, fresh, strictly
projected eligible completions; they are not reservation, proof, or terminal
outcomes of a reserved canary. There are no per-repository, delivery, run, URL, raw error,
credential or payload labels. `handoff_acknowledged` is an acknowledged
receiver response, not successful membership evaluation or device delivery.

For a no-send canary, compare counter observations from before activation:
no `reserved` observation means the potential admission has not been seen;
a reservation without a terminal observation is pending or inconclusive at
the operator's deadline; `native_receipt_validated` establishes local HMAC/committed terminal/final
receipt evidence only; `attestation_proved` establishes stronger provider
proof only in the separate provider-attested mode. Other terminal outcomes are inconclusive/refused, never success. Stop
or recovery invalidates outstanding work; process crashes can lose in-memory
observations. Counters are observational only: no new retries, provider
polling, queue expansion or persistence of sensitive data. Before activating any mode, verify deployment-level restriction of the
existing `/metrics` endpoint to authorized operators (for example, a local
loopback-only scrape with public proxy access blocked). The application route
itself does not provide access control. Keep the source off if this cannot be
verified. Do not publish these operational diagnostics or infer actual device
receipt from them.

Local tests use synthetic event data, actual HMAC HTTP entry and SQLite
receipt/transition behavior, private local transport fixtures and (for the
separate provider mode) injected offline provider responses. They do not
establish actual live events, production receiver authority, browser/OS receipt
or operational activation.
