# Optional CI completion source (private integration boundary)

CI completion notification emission is **off by default**. The normal server
constructs its existing webhook handler unless the operator explicitly supplies
`CI_COMPLETION_CONFIG_FILE` pointing to a valid private configuration file.
Missing or invalid configuration leaves native ingestion enabled and CI
notifications off. No credential, destination, signing key or repository list
is built in. The optional constructor requires an explicit github.com source,
owner, activation instant, independent live-origin proof and bounded sink.
The private receiver must independently check current authoritative portfolio
membership by exact numeric repository ID and full name.

## Modes and deployment gates

- **`attest` (no-send canary):** exact single numeric repository identity,
  activation instant, configured HTTPS webhook endpoint and a dedicated
  GitHub webhook-read credential. No signing key, audience or socket is
  allowed. The adapter reserves at most one matching potential new admission,
  independently checks original live delivery provenance, and reports only
  whether proof succeeded. It does not send a notification or invoke a private
  receiver. A failed or non-new reservation can make the canary inconclusive;
  no automatic repeat, synthetic event or historical redelivery is performed.
- **`enabled`:** only after operational approval and successful no-send proof,
  use the same authenticated provider proof, a separately provisioned Ed25519
  signing key, configured HTTPS audience and private local Unix-domain socket
  to hand off a signed bounded candidate. A canary-repository setting is not
  allowed in this mode. Receiving, checking dynamic membership, deduplicating,
  and delivering a device notification are independent receiver responsibilities.

The configuration, credential and signing key are read only from canonical
absolute private owner-only files, with a private parent and bounded reads;
there are no secret values in the repository or examples. Provision the minimal
provider read scopes, verify the actual provider records the response header,
qualify the separately governed receiver, and explicitly authorize production
deployment and activation before supplying any configuration. The provider
credential needs repository Webhooks read access (including required Metadata
read access) for the intended scope; no GitHub write scope is required here.

## Admission and emission

1. Only the private path from existing successful HTTP HMAC verification can
   prepare a completion marker. Direct and relay `Ingest` calls, jobs,
   reconciliation, and prior durable or legacy backlog do not qualify.
2. Parse exact raw `workflow_run` action/status `completed`, explicit positive
   integer identity, attempt, native conclusion, workflow name (not display
   title), head SHA, repository full name and stable ID. The raw bare repository
   name must agree with the native domain projection; nested identity, if
   present, must agree. Unknown or ambiguous metadata suppresses only the
   notification, not ordinary ingest.
3. Require both native completion observation (`updated_at`) and trusted
   admission receive time to be at or after activation, completion <= receipt
   <= current time, and strictly inside a five-minute expiry. Recovery-mode
   transitions invalidate the ingress generation and queued markers.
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
6. For a new authenticated HTTP admission only, the source binds an opaque
   random correlation nonce to its 202 response and waits until the response
   writer has completed, then allows a short provider-recording delay. This
   does not change the native acknowledgement status or durable receipt.
7. A single asynchronous finite process-local queue dispatches only typed
   candidates. Before attempting a sink in enabled mode, the adapter matches
   the exact active hook, numeric repository identity, original non-redelivery
   202 `workflow_run` completion and recorded response nonce using bounded,
   read-only GitHub API requests. Stop on absent, inconsistent or uncertain
   proof, expiry, recovery, capacity, rate-limit cooldown or adapter failure.
   There is no scheduled polling or automatic retry; downstream receiver owns
   its persistent event claim and independently verifies membership and freshness.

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

An inbound GitHub HMAC-authenticated webhook does **not** by itself establish
that a recent, never-admitted GUID is an original live delivery, rather than a
manual redelivery. The independent injected proof must establish that
distinction; without it no operational integration may be enabled. A local
explicit recovery pause/suppression manifest plus expiry and deduplication can
reduce replay risk, but is not equivalent to an independent original-delivery
attestation. An actual provider must preserve the custom response header and
expose it to the authorized reader; this requires an approved live no-send
canary, not merely a successful local fixture. Enabled mode performs only the
bounded signed handoff after proof; it is not itself a device notification.

This is deliberately best-effort, at-most-once source emission, not a durable
outbox. A race, restart, process crash, queue overflow, missing metadata or
uncertain adapter result can lose an alert; native durable processing never
depends on that alert. Recovery pause invalidates queued work, but cannot
undo an already-started adapter attempt. Adapters must honor cancellation;
a misbehaving blocked adapter stalls only the bounded optional worker, not
the webhook handler. The default server has no worker or adapter.

Local tests use synthetic event data, actual HMAC HTTP entry and SQLite
receipt/transition behavior, injected offline provider responses and private
local transport fixtures. They do not establish production receiver authority,
actual provider provenance, browser/OS receipt or operational activation.
