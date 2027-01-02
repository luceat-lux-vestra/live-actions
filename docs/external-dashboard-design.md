# External Dashboard expansion

Status: implementation in progress. Production baseline: 416b9f5c.

## Scope
Keep the existing Dashboard, runner demand, Failures and Runner Labels semantics unchanged.
Rename External Checks to External Dashboard and add an overview above the existing
Check runs, Commit statuses and Review activity tabs. The core is provider-neutral:
external CI/CD, security, quality, review and custom GitHub checks all use the same
identity and state rules. No external provider credentials are required by default.

## Evidence and counters
* Check runs: one representative per repository ID and check ID, using the existing
  native timestamp ordering and native Actions exclusion rules. A nonterminal
  representative with conflicting evidence is unknown, not running. Aged observations
  are stale, not completed. Use the older of the chosen observation receipt and native
  start (when present) for freshness; a late delivery must not reset an old start.
  Undated repeated observations of the same state use the earliest receipt as a conservative age bound. Missing native start for an in-progress observation is unknown. Queued/requested/
  pending/waiting observations may lack a start. Unknown native states remain unknown.
* Commit statuses: one latest publication per repository, SHA and context; pending
  does not distinguish queued from running. Context is not an authenticated provider.
* Review activity: requests, progress, publication, rate-limit and failure are evidence,
  not execution IDs. Do not infer active execution from an unmatched request or generic
  bot comment. Correlate only when a stable execution identity is available.
* Never add counts across those sources unless identity equivalence is proven. Show
  source-specific metrics and coverage limitations. No provider-name allowlist.
* Terminal conclusions remain native. A successful check is not proof of review quality.

## Implementation increments
1. Check-run summary projection and regression tests, independent of workflow metrics.
2. Expose bounded read-only summary API, add External Dashboard heading, cards and
   filters, reuse SSE invalidation and polling; test errors and empty states.
3. Active check list, observed history and duration/volume metrics (no invented queue
   or runtime measurements); add separately labelled legacy status/review evidence.
4. Validate real provider deliveries, determine whether optional GitHub reconciliation
   can improve stale state, benchmark retained-history scans on S10, and verify existing
   Actions behavior. Do not rewrite deployed migrations 3–5; new migrations must be additive.
5. Review on fork, redeploy, verify actual usage, then submit upstream focused changes.
   No upstream PR or deployment of intermediate commits.

## Acceptance
Counters reflect the full selected scope, not one paginated UI result. Source filters
use stable identities. Stale and ambiguous observations do not count as running.
Repeated check IDs across repositories are distinct; duplicate deliveries do not
increase counts. Native GitHub Actions checks do not double-count. Missing evidence
is distinguishable from a confirmed zero. Preserve existing raw views and security
boundaries. No regression in workflow metrics, SSE, retention or restart behavior.

The summary response includes a bounded 25-identity nonterminal preview from the same classified SQL snapshot as the counters, ordered by running, pending, then uncertain/stale. The complete raw evidence views remain independently paginated.

## Deployment acceptance boundary
The existing origin/CSRF checks do not authenticate operators. Before exposing any
private repository evidence, require authenticated reverse-proxy access to all
read endpoints and UI (including SSE), leaving only the signed webhook route
public. Validate denial without credentials. See SECURITY.md. This is an operator
deployment requirement, not a claim that the application implements authentication.

The overview request generation is keyed only by repository/app/native scope, not
history pagination or status. Its retry is independent from the history query.
Fallback polling runs after 30 seconds of idle time following a completed refresh
batch; live invalidations already trigger refreshes. Multi-client summary query
cost remains subject to production benchmarking and further optimization.

## Observed completion history
The period chart counts the currently selected representative completion of each
retained check identity by its native completion time, within a half-open rolling
window. It does not reconstruct concurrent running/pending counts or attempt
history from missing intermediate events. Missing completion times are excluded.
Failure means the native conclusion is exactly failure; other conclusions are
included in completed, not relabelled as failure. Mean timestamp duration uses
non-skipped completions with valid native start/end timestamps; the sample count
is displayed. No valid duration samples means unavailable, not zero.
The bounded bucket response and separate scope/period request generation are
independent of raw history pagination. Migration 7 adds a partial completion-time
index without rewriting deployed data. The query still resolves each candidate
against all observations of that identity, so a later reopen is not counted as
a current completed identity. The period chart is retrospective observed evidence,
not a complete provider execution log; retention and delivery gaps limit coverage.

## Legacy status and review evidence overview
Legacy status counts select the latest publication of each repository/SHA/context
stream, independently of history pagination and state filters. Pending is not
running; old pending publications are stale according to EXTERNAL_CHECK_STALE_HOURS.
Terminal native states remain separate. No check-run counts are added to these totals.

Review overview counts classified observations received for a rolling 24-hour
native occurrence window. Its bounded latest-signal preview groups by repository,
PR, classified provider and actor; it is evidence, not correlated executions.
Generic preparation messages remain Unclassified and show their actual bot actor.
Multiple requests, edited progress messages and publications can refer to the
same execution; no counts are interpreted as currently running or matched.
The preview does not claim authoritative status, and source history remains available.

Migration 8 adds indexes for review native occurrence time, normalized workflow/job creation retention predicates, and check representative ordering. Completion-history candidate selection now applies scope predicates before identity lookups and rechecks them against the chosen representative; the query returns only required scalar fields rather than decoding every full snapshot. Exact native timestamp arithmetic remains in Go. The query is still proportional to the selected completion population and requires load testing on S10.

Workflow jobs retain native attempt metadata via additive migration 9. Legacy rows stay unknown until matching evidence arrives. The job table displays all retained jobs with explicit earlier/current/newer/unknown attempt labels, preserving evidence from partial reruns instead of silently hiding earlier successful jobs. Queued/stale run filters exclude only positively identified earlier attempts; unknown and newer job evidence remains visible. Runner demand and historical job analytics remain job-based.

The live check overview uses a per-database bounded cache with 2-second maximum age, coalesced identical requests and a global cap on concurrent distinct scope queries. Check inserts and committed retention cleanup invalidate cached results; in-flight old-generation responses are returned to existing waiters as valid query snapshots, but are not published as fresh cache entries. This prevents sustained ingestion from starving a successful read. Explicit cutoff queries remain uncached. Stale transitions may lag by the short cache TTL and normal dashboard refresh cadence. Errors are not cached.

## Scope freeze
Authentication and authorization architecture is outside this contribution. The deployment guidance in SECURITY.md documents the existing operator security boundary; new endpoints must preserve the same read-side protections. Do not infer review execution identity from unmatched requests and bot responses. Further provider-specific correlation requires stable source identifiers and is a separate enhancement, not an acceptance requirement for the provider-neutral evidence dashboard.

## Replay regression fix
Transient persisted delivery failures defer eligibility for 30 seconds, without modifying native or receipt timestamps or discarding the payload. Both scheduled and shutdown replay skip not-yet-eligible rows; they remain pending across restarts. Known malformed workflow JSON is permanent, while database failures remain retryable. This addresses the shared replay regression introduced by retaining transient external-check failures. It is not a new queue, dead-letter service, or delivery guarantee.

Final review hardening: coalesce summary queries by scope even across invalidation; other scopes wait within the request deadline for a query slot. A completed snapshot from an invalidated flight is never cached. Same-query history refresh failures preserve last successful rows with an explicit warning. Synthetic stale completion timestamps do not prolong retention.

External evidence timestamps must be encodable as RFC3339 and normalize to a four-digit UTC year; reject invalid inputs before persistence instead of changing the existing ordering-key format. Repository and cursor filters use fixed optional SQL predicates with bound parameters. Late nonterminal evidence can enrich a matching legacy job's missing attempt without changing its terminal lifecycle.

Persisted workflow replay defers later events of the same ordering key behind earlier deferred events, including within the current batch; unrelated keys and immutable external evidence can proceed.

Migration 15 adds a pending-row covering index on ordering key, event type, retry eligibility and native ordering tuple. Both replay queries share the eligibility predicate and use the indexed deferred lookup instead of repeatedly scanning a materialized deferred set. The age range index remains unchanged; the age cutoff applies to replay candidates, not to earlier blockers. When no pending retry is deferred, the uncorrelated guard avoids per-key searches. Large eligible backlogs may still require sorting, and highly skewed keys can increase lookup cost. The prior binary can ignore this additive index; existing migrations are unchanged.
 The existing live ingest fast path is unchanged and this does not guarantee delivery ordering for events never persisted. A trusted run completion with an invalid optional URL retains the stored validated URL instead of blocking repair. Quick Start explicitly documents the trusted operator boundary.

SSE invalidation is separated by evidence stream (external_checks_update, commit_statuses_update, review_activity_update). Check history and summary no longer rescan on review-only or status-only activity; each view retains its normal idle polling fallback.

Shared review commands are provider-unclassified requests. Migration 11 corrects historical PR-Agent request labels generated by the old shared-command parser without altering source IDs, receipt times, or provider-specific bot observations. The raw command was not stored, so provider execution attribution cannot be reconstructed.

Startup reapplies the idempotent shared-command correction after schema migrations, because an older binary may write legacy labels to the same volume during rollback. When both labels exist for the same observation identity, the earliest local row and its receipt time are preserved; only the duplicate is removed. This is not a general migration rollback mechanism.

Final validation: summary callers use a fixed minimum generation observed on entry, so post-insert refreshes cannot consume older in-flight snapshots. Workflow job metrics consume transaction-confirmed lifecycle writes and prior status, not a separate read. CodeRabbit rate-limit text must follow the exact accepted standalone envelope marker.

## Declarative review classification

GitHub envelope validation and rule matching are provider-independent. The bundled YAML registry is replaceable at startup via REVIEW_ACTIVITY_RULES_FILE. The engine validates version, fields, supported evidence types, exact user requests and bot event selectors. No vendor-specific branches or message strings live in classifier Go code. Ordered first-match rules use exact body, first nonblank header, standalone marker within ten lines, and optional immediate reply prefix. Unknown submitted bot reviews use the actor identity; arbitrary unknown comments are ignored. Review summaries and inline findings are not inferred to be new completed executions. Confirmed observed fixtures: CodeRabbit, Qodo and PR-Agent comments; cubic, HeyDeer and Greptile submitted reviews. Existing shared-command evidence and migration 11 remain unchanged; previously ignored comments are not backfilled.

## Final architecture decision

See [ADR: Provider-neutral external evidence architecture](adr-external-evidence-architecture.md), which supersedes any implication that the rule registry is a prerequisite for standard events. Deployment and alert streams are deferred; review publication is collected independently of rule registration. Non-review service acceptance is tested with synthetic unknown app fixtures, not claimed as verified production coverage.

Migration 12 adds classifier-write provenance and a partial native-review identity constraint. The current writer records version 1; legacy-only repair uses a separate SQL resource and never modifies current classifications. Binary-only rollback to versions with unscoped migration 11 repair is unsafe; restore the pre-upgrade backup. See ADR upgrade boundary.

Summary refreshes can start a newer-generation successor while an older query is running, subject to the same global cap of two concurrent loads. Older queries cannot remove or overwrite successors. Under full saturation callers remain deadline-bounded. Historical snapshot decoding remains compatible with pre-validation timestamps; new writes retain strict validation. Completion duration arithmetic uses native seconds and fractional nanoseconds without time.Duration saturation. Attempt-only enrichment triggers a workflow refresh without recording lifecycle metrics.
