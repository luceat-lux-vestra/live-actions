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
admission gate, waits for HTTP shutdown (or closes active sockets on timeout),
then waits for in-flight admission reservations before stopping the worker.
The final replay passes a five-second context through domain writes and receipt writes; interrupted work stays pending to resume after restart.

The original signed-body SHA-256 fingerprint, delivery ID, event type, ordering
key, first receipt time and terminal result are retained in the compact
receipt. The fingerprint establishes request/redelivery identity; this is not an on-disk corruption checksum on every replay. Successful processing clears the pending row's raw payload in the
same transaction as the receipt transition. Successful compact receipts are
retained for at least seven days, or the configured longer data retention.
Pending/permanently failed receipts are not aged out. Operational review is
needed for permanently failed records; missing/empty replay payloads are individually marked failed with a bounded reason so unrelated healthy rows can progress. A failed receipt does not reopen on
redelivery. Payload limits are logical limits (10 MiB/request, 64 active
admission reservations, 10,000 unresolved pending or failed rows, and 256
MiB retained unresolved raw payload). Existing unresolved rows count toward
those limits. The SQLite file/WAL/index size is **not** capped by this bound.
No work is discarded to make room for new deliveries. Admission has a
five-second transaction context deadline. SQLite contention and filesystem
limits must be qualified on the target.

The existing SQLite WAL and NORMAL synchronous policy provides persistence
across ordinary process crashes under a functioning OS/filesystem, not a
guarantee across OS failure or power loss. No blanket synchronous setting
change is made. Existing ingest queue metric names and /readyz depth/capacity
fields now refer to active admission reservations (not memory-owned work);
they do not report the durable backlog. Admission failures are separately
counted. The flush count measures attempts, not verified effects.

Before production cutover from an older writer, separately confirm actual
SQLite schema/backup/restore, unresolved row counts and sizes, recovery and
latency on the target Android runtime, cloud/webhook intake scope, and
operator-approved recovery of legacy 202s not corroborated by durable evidence.
Do not roll back to an older writer while intake is active: that writer
does not honor the new receipt contract even if it opens the new schema.
The down migration is for disposable validation, not live data deletion.
