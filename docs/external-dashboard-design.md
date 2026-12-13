# External Dashboard

The External Dashboard extends the external-checks baseline without changing the native workflow dashboard. See [architecture decision](adr-external-evidence-architecture.md).

## Evidence

- Check runs: one representative per repository and check identity. Nonterminal evidence that is ambiguous or lacks required timestamps remains unknown. Old nonterminal evidence is stale, not completed. The overview counts the selected repository/app scope independent of pagination.
- Completion history: representative completion counts and native failure conclusions in bounded time buckets. Mean duration uses only valid non-skipped start/end samples; unavailable duration is not zero.
- Commit statuses: latest publication per repository, SHA and context. Pending does not imply an active execution.
- Review activity: standard submitted bot reviews and recognized PR comment evidence. The optional ordered YAML registry classifies nonstandard comments and aliases bot actors. Native submitted reviews do not require a matching rule. No raw comment text is persisted or spilled.

Do not sum counts across evidence streams or infer unique provider executions. Missing deliveries and retention limit coverage. Existing runner metrics remain unchanged.

## Query lifecycle

Per-source SSE invalidation and coalesced refreshes keep check, status and review activity reads independent. Cached check summaries coalesce concurrent identical scope queries, bound distinct loads and invalidate after writes or committed retention cleanup. Cancel and join cache-owned queries before database shutdown. History and lists are bounded; query costs depend on the selected retained population.

## Scope

Workflow attempt tracking, optional reconciliation, generic persisted-event retry changes, and access-control changes are not included. New review events use context-aware synchronous ingestion with explicit unavailable versus queue-full results for the existing HTTP and WebSocket transports.

## Validation

Validate migrations from the external-checks baseline, native identity and review deduplication, unknown providers, retention, strict timestamps, query cancellation, UI filters and SSE refresh behavior. The integration deployment is separate from this extracted contribution; the fork schema 14 is not interchangeable with this branch's schema 8.
