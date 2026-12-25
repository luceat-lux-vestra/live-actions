# Durable webhook admission (schema 18)

The asynchronous workflow_run, workflow_job, check_run and status handlers no
longer acknowledge an in-memory enqueue. A new accepted delivery commits one
pending row in the existing local webhook_events queue and a compact immutable
admission receipt before HTTP or relay acknowledgement. The existing synchronous
review-activity path already commits metadata before acknowledgement and does
not persist raw comment bodies. Its existing recognition and duplicate
semantics are unchanged.

| Admission result (asynchronous event) | Response |
| --- | --- |
|new committed payload, or matching receipt with intact pending replay row|202 persisted|
|matching previously processed receipt|200 already processed|
|conflicting raw request fingerprint/event identity, or existing legacy spill without a verifiable raw request fingerprint|409 conflict|
|matching permanently failed receipt|422 operator review required|
|closed admission, admission capacity, uncertain persistence, or incomplete pending evidence|503 redelivery required|

A 202 means committed pending work (which may be processed before the response
arrives). It is not evidence that the native state changed. A processed receipt
means the handler completed successfully, including a no-change replay; the terminal receipt is finalized separately. Native job/run writes record an effect marker in the same transaction as the mutation; a matching replay skips a second mutation and preserves the reconciliation update clock. Check/status observations retain their existing GUID-based idempotency. This is at-least-once processing, not exactly-once side effects. A crash after a domain commit but before receipt completion leaves the original payload pending for safe state replay. Local update timestamps, notifications and metrics are not exactly-once effects. Retained legacy rows remain replayable without
manufacturing historical admission evidence.

Only the replay worker processes the committed asynchronous payload. Its wake
channel is a coalescing hint, with periodic scanning for restart and deferred
retry eligibility. Existing workflow ordering and status/attempt precedence
remain in effect. Before shutdown, the server closes a mutex-protected
admission gate, signals dashboard SSE streams to finish, waits for HTTP
shutdown (or closes active sockets on timeout),
then waits for in-flight admission reservations before stopping the worker.
The stream signal does not cancel ordinary requests or interrupt a frame
write in progress; the existing frame write deadline and HTTP shutdown
timeout still bound the fallback. A dashboard request dispatched after that
signal receives 503 rather than a new stream. If shutdown skips the initial
frame before any response is committed, the request receives 503 rather
than an empty 200.
The final replay passes a five-second context through domain writes and receipt writes; interrupted work stays pending to resume after restart.

This guarantee begins at a committed local admission. It does not establish
lossless source delivery across an ingress interruption. In optional WebSocket
relay mode, the shared gate closes at HTTP shutdown start, while the relay
connection may remain open during the HTTP drain. An otherwise admissible
frame dispatched locally after closure returns a non-success 503 (the
subscriber sends the ACK if its connection remains writable) and creates
no accepted receipt. The
temporary hook/relay protocol is undocumented; neither automatic redelivery
after 503 nor preservation of unreceived frames at hook removal/reconnect is
established here. Treat that interval as an intake/coverage gap requiring
separate transport-specific recovery qualification. Do not infer lossless
relay shutdown or provider replay from durable local 202s or from the
synthetic relay test. The test proves actual local ACK status and receipt
presence/absence only; it makes no live provider guarantee.

The original signed-body SHA-256 fingerprint, delivery ID, event type, ordering
key, first receipt time and terminal result are retained in the compact
receipt. The fingerprint establishes request/redelivery identity; this is not
an on-disk corruption checksum on every replay and cannot reconstruct a
payload. Successful processing clears the pending row's raw payload in the
same transaction as the receipt transition. Successful compact receipts are
retained for at least seven days, or the configured longer data retention.
Pending payloads and compact failed receipts are not aged out. A failed
receipt does not reopen on redelivery.

### Pending intake and terminal failure evidence

Pending intake has logical limits (10 MiB/request, 64 active admission
reservations, 10,000 pending rows and 256 MiB pending raw payload).
These are independent of terminal failed evidence; permanent failures
cannot permanently exhaust the pending budget. For newly admitted
deliveries a permanent failure commits the bounded reason, failed outcome,
payload disposition, and any clearing of its body in one transaction:

| Failed payload disposition | Local raw body |
| --- | --- |
| retained | Retained temporarily within the independent 64 MiB failed raw budget |
| compact_budget | New body cannot fit that budget; compact evidence only, existing retained bodies are not evicted |
| compact_missing | Missing or empty replay payload; compact evidence only |
| expired | After seven days from terminal failure, managed raw cleared but compact evidence kept |

Failed compact receipt/failure metadata remains even if the raw body is
absent. Raw retained under this policy is diagnostic evidence, not automatic
replay permission; a matching failed GUID still returns 422. Only managed
retained failed raw becomes eligible for expiry at seven days. The bounded
expiry sweep runs at startup and every minute, so physical cleanup can lag
during downtime, backlog or storage failure; exact time eligibility is
checked before clearing. No existing legacy failure body is purged or
assigned a fabricated receipt. Legacy failed raw, including old spills that
later fail without a verifiable receipt, is grandfathered and reported
separately. Missing payload failures are isolated so unrelated healthy work
can progress.

The SQLite file/WAL/index size and compact receipt metadata are **not**
capped by these logical raw-payload budgets; actual target storage and
legacy retained raw must be qualified separately. Schema 18 initializes
pending and failed row/payload-byte counters and a bounded terminal-failure
reason/disposition breakdown once from existing legacy rows, then maintains
them transactionally with ordinary queue mutations. New admission reads the
single usage row rather than rescanning stored payload bodies. Missing or
invalid accounting fails closed for new work; matching existing receipt
outcomes can still be resolved independently. This accounting is not a
checksum for arbitrary out-of-band database changes. Admission has a
five-second transaction context deadline. Pending work is never discarded
to make room for new deliveries.

The existing SQLite WAL and NORMAL synchronous policy provides persistence
across ordinary process crashes under a functioning OS/filesystem, not a
guarantee across OS failure or power loss. No blanket synchronous setting
change is made. Existing ingest queue metric names and /readyz depth/capacity
fields now refer to active admission reservations (not memory-owned work);
they do not report the durable backlog. /readyz additionally reports durable
pending rows/bytes and limits, failed rows and total failed raw bytes,
managed failed raw bytes and budget, and legacy failed raw bytes. It reports
not ready when a pending limit has been reached or usage cannot be read.
Both pool pings and the durable usage read share a two-second request-derived
probe deadline. On a usage error, `durable_admission=unavailable` remains the
readiness result, and `durable_admission_error` gives a bounded diagnostic
category. `inconsistent_state` indicates absent or invalid accounting;
`schema_or_query_error` includes a missing table/column but does not by itself
prove a migration-version mismatch. `deadline`, `canceled`, `contention`,
`storage` and other `database_error` values identify different investigation
paths without returning raw usage-query errors.
Larger requests may be refused before the absolute byte cap when remaining
headroom is insufficient. Failed raw budget pressure is independent of intake
readiness: new terminal failures that cannot retain raw receive explicit
compact evidence instead.

Prometheus exposes one consistent admission diagnostic snapshot via
`live_actions_webhook_admission_usage_rows` (pending/failed),
`live_actions_webhook_admission_usage_payload_bytes` (pending, failed total,
managed_failed, legacy_failed; do not add the failed total to its breakdown),
`live_actions_webhook_managed_failed_payload_byte_limit`, and
`live_actions_webhook_terminal_failure_rows` (bounded reason/disposition;
legacy evidence without a prior reason is legacy_unknown and without a
managed disposition is legacy_untouched). The availability gauge reports
missing usage as unavailable, not zero. Admission failure reasons are separately
counted (capacity, reservation, closure, contention, canceled/deadline,
storage, inconsistent state, schema/query error or other database error); raw database errors
and signed-body text are not emitted at admission. The flush count measures
attempts, not verified effects. The server fails startup if the dynamic
admission collector cannot be registered, rather than serving stale or missing
admission observability (including a duplicate collector with an old DB).

### Operator workflow (local authorisation only)

Use aggregate diagnostics to identify a pending backlog, failed reason or
retained-evidence pressure. For an individual investigation through existing
owner-authorized local SQLite access, use bounded read-only metadata queries
such as:

```sql
SELECT delivery_id, event_type, received_at, terminal_at, outcome,
       failure_reason, failed_payload_disposition, native_effect_committed
FROM webhook_admission_receipts
WHERE outcome = 'failed'
ORDER BY terminal_at DESC, delivery_id
LIMIT 100;

SELECT delivery_id, event_type, received_at, failure_reason
FROM webhook_events
WHERE status = 'failed' AND failed_payload_disposition IS NULL
ORDER BY received_at DESC, delivery_id
LIMIT 100;
```

Do not export raw bodies or fingerprints, expose individual failure metadata
through public dashboard routes, or infer replay permission from a compact
receipt. The current server has no verified owner-only individual-failure
HTTP route; these bounded local metadata queries and aggregate diagnostics
are the operational view. Review the exact failure reason/disposition,
investigate provider/local stored evidence when available under owner
authorization, and make a separate explicit recovery decision. There is no
automatic reopening or redelivery of failed receipts in this change.

Before production cutover from an older writer, separately confirm actual
SQLite schema/backup/restore, unresolved row counts and sizes, recovery and
latency on the target Android runtime, cloud/webhook intake scope, and
operator-approved recovery of legacy 202s not corroborated by durable evidence.
Do not roll back to an older writer while intake is active: that writer
does not honor the new receipt contract even if it opens the new schema.
The down migration is for disposable validation only and uses
SQLite DROP COLUMN (SQLite 3.35+); the application ships its own
modernc SQLite driver. It is not an operator live-data deletion procedure.
A redelivery's identity intentionally uses the original signed request
bytes, not normalized JSON; a changed transport encoding under an
existing GUID is a conflict, not an inferred duplicate.
