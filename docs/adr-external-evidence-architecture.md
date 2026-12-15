# ADR: Provider-neutral external evidence architecture

Status: Accepted for implementation; release gates pending.
Related: fork PR #4 (integration), #6 (review partition), upstream issues #28 and #29.

## Context and decision

Live Actions monitors GitHub-observable activity, not the internal execution state of every external service. Keep the native workflow dashboard unchanged. External CI, quality, security, coverage, review, deployment checks and arbitrary integrations share the same ingestion contracts; a service category is optional metadata, never a prerequisite for collection. A source is not a vendor and a vendor can emit several evidence types.

| Source | Identity | Interpretation |
|---|---|---|
| Workflow | run ID and job ID; attempt is metadata | latest known run attempt supersedes the run row; no per-attempt run history |
| Check run | repository ID + check ID; app ID for discovery/filter | retained representative, native state, unknown/stale distinguished |
| Commit status | repository ID + SHA + case-insensitive context | latest publication; sender is actor, context is not verified vendor |
| Submitted bot review | repository/PR/review ID | publication evidence even with empty body or no matching rule |
| PR comment | repository/PR/comment ID + observation time/kind | only explicit recognized evidence |

Do not sum across streams or correlate by display name, commit alone or adjacent timestamps. Do not infer unique execution, success, active state, or absence of activity from missing deliveries. Retain source-specific identifiers and timestamps. Native Actions checks are excluded only on positive native identity. Existing per-source SSE signals and retention remain.

## Classification boundary

Standard check/status and submitted bot review collection must work without provider registration. Optional YAML rules interpret nonstandard PR comments and alias known submitted-review actors. A submitted review alias cannot override the native evidence kind or inspect its body; an unmatched bot review uses its actual login, even with an external registry. Unknown arbitrary comments are ignored. Shared commands remain unclassified by default. Human commands must be exact newly created requests. Use validated bounded literal matchers, immutable registry loaded at startup, deterministic first match; no executable rules, vendor-specific Go branches, polling, or external provider credentials. No raw comment-body persistence. Changing rules is prospective, not historical reclassification.

## Alternatives and scope

- Per-vendor adapters: rejected for ingestion; brittle and redundant for standard GitHub events.
- Unified execution table or global running total: rejected; source identity and lifecycle differ.
- General-purpose plugin/rule DSL: rejected; unnecessary complexity and trust exposure.
- Service-type categories: defer until a real filter/use case exists; do not infer categories from names.
- deployment/deployment_status: best next candidate if real deployment visibility is missing, but a separate typed stream with deployment ID and state semantics, not a check synonym. Require real event fixtures and usage demand before implementation.
- check_suite: defer; grouping is not another execution count.
- code/dependency/secret scanning alerts, releases, issues: different lifecycle and security scope; not part of this contribution.
- Vendor-direct API or non-GitHub services: out of scope. Missing webhook evidence stays unknown; no promise of complete external activity.
- Auth/authz: unchanged; existing trusted operator boundary and deployment guidance apply.

## Acceptance

1. Unknown non-review providers accepted, duplicate delivery idempotent, same app display label/different IDs independent, source counters and native workflow metrics isolated.
2. Unknown standard bot reviews accepted even with replacement rules; explicit Qodo comments and ambiguous requests classified correctly; invalid rule file rejected.
3. CI/linter, independent review of a completed implementation, direct verification of unresolved findings, and real S10 webhook/SSE/UI checks before upstream. For this integration only, use incremental review when the full-review file cap prevents a whole-PR review; record the coverage limitation. Do not create artificial review-only splits.
4. Do not expand DB schema or APIs just to categorize vendors. Migration 12 is a correctness exception: classification provenance isolates legacy repair, and a partial unique index enforces native review identity independently of labels. Migration 13 adds a retry-eligibility index without changing stored evidence; the normalized age index already belongs to migration 6. The age-specific query selects the normalized age index explicitly; large eligible backlogs can require a sort, while the grouped replay path keeps its separate query plan. Migration 14 repairs only legacy year-10000 ordering keys (a UTC offset could cross the four-digit year boundary before strict ingress validation). A prefix sorts these keys after ordinary timestamps; native snapshots, nanoseconds and receipt metadata are unchanged. Normal history windows exclude these out-of-range keys. Record actual observed service coverage separately from synthetic fixture coverage.

References: [GitHub webhook events](https://docs.github.com/en/webhooks/webhook-events-and-payloads), [Checks API](https://docs.github.com/en/rest/checks/runs), [Commit statuses](https://docs.github.com/en/rest/commits/statuses).

## Upgrade and rollback boundary

Schema 12 preserves intentional new classifier labels on restart. Previously stored observations have legacy provenance (version 0), and only those rows are eligible for historical shared-command repair. Existing duplicate submitted reviews are reduced to their earliest stored observation. Older binaries that rerun the unscoped migration 11 repair are not safe against a post-upgrade volume; restore the pre-upgrade database backup before rolling back to such a binary. The raw historical command text is unavailable and cannot be reconstructed.
