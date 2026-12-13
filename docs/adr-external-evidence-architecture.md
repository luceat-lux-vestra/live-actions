# ADR: Provider-neutral external evidence architecture

Status: Proposed.
Related: external checks contribution (upstream #31).

## Context and decision

Live Actions monitors GitHub-observable activity, not the internal execution state of every external service. Keep the native workflow dashboard unchanged. External CI, quality, security, coverage, review, deployment checks and arbitrary integrations share the same ingestion contracts; a service category is optional metadata, never a prerequisite for collection. A source is not a vendor and a vendor can emit several evidence types.

| Source | Identity | Interpretation |
|---|---|---|
| Workflow | existing run and job identity | unchanged native dashboard; not aggregated with external evidence |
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

References: [GitHub webhook events](https://docs.github.com/en/webhooks/webhook-events-and-payloads), [Checks API](https://docs.github.com/en/rest/checks/runs), [Commit statuses](https://docs.github.com/en/rest/commits/statuses).

## Schema and upgrade

The upstream external-checks baseline provides schema 4. This follow-up adds review activity and its native submitted-review identity in migration 5, completion history index in 6, occurrence and representative indexes in 7, and a legacy ordering-key correction in 8. The latter preserves snapshots and nanosecond precision. Fork-only intermediate migrations and rollback repair are not part of this contribution. Do not install this branch on a fork database already upgraded to a divergent schema.

Native workflow lifecycle, reconciliation, generic queue retry and authentication are outside this contribution. Tests must verify independent source counts, deduplication, cache lifecycle, bounded history, and unchanged native workflow behavior.
