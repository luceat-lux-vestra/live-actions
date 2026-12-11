# External checks: implementation contract

Related: [upstream #29](https://github.com/gateixeira/live-actions/issues/29), [#28](https://github.com/gateixeira/live-actions/issues/28).

## Evidence and limits

On 2026-12-11, the GitHub Checks REST API returned a CodeRabbit check
(`app.slug=coderabbitai`, `status=completed`, `conclusion=skipped`)
on [bruno-vscode #126](https://github.com/usebruno/bruno-vscode/pull/126).
Its `pull_requests` array was empty. Checks on MarkFlow #666 also
included native Actions checks (`app.slug=github-actions`). These
are REST observations, not a captured webhook sequence, and do not
establish whether a manual full review creates a new check ID.

GitHub repository and organization check_run webhooks emit created
and completed actions, not every intermediate transition. See
[GitHub's webhook contract](https://docs.github.com/en/webhooks/webhook-events-and-payloads#check_run).
A dashboard must distinguish observed nonterminal status from a
confirmed running state. An empty PR association is valid.

## Boundaries

- Use the existing transport-neutral `WebhookHandler.Ingest` and
  `EventHandler` registry for HTTP and WebSocket.
- Reuse the existing ordering queue, but keep check lifecycle rules
  separate from workflow job priorities. Inspect same-ID reopen behavior
  before deciding which lifecycle updates can be rejected.
- Add a dedicated SQLite migration and read/write methods. Identify check
  runs by repository ID and check run ID; retain SHA, native status,
  conclusion, optional app identity and PR associations, URLs and times.
  Use stable app IDs when present and do not key records by display name.
- For legacy commit statuses, preserve distinct status IDs and derive a
  latest view per repository, commit SHA and context using upstream
  timestamps and deterministic tie-breaking.
- Do not assume all statuses are external or all contexts are unique
  providers. Use authoritative metadata for Actions classification;
  keep unclassified sources visible and separate from runner metrics.
- Make stale an observation/freshness flag, not a replacement for
  the upstream status. Optional reconciliation may be added later.
- Reuse current origin validation, API pagination, SSE lifecycle,
  repository discovery, retention and embedded React UI. Validate
  external links before rendering them; do not render provider HTML.
- No provider secrets, name allowlist or vendor-specific API is needed
  for the core. Provider-specific review modes are not guaranteed by
  GitHub and are explicitly not part of the initial contract.

## Integration map

| Area | Existing integration point |
| --- | --- |
| Registration | handlers/event_handler.go |
| Ingest | handlers/webhook_handler.go |
| Ordering | internal/services/event_ordering_service.go |
| Persistence | internal/database/interface.go, migrations, mock.go |
| HTTP routes | cmd/server/server.go, handlers/api.go |
| Repository discovery | internal/database/repo_filter.go |
| Cleanup | internal/services/cleanup_service.go |
| Live updates | handlers/sse_handler.go, frontend/src/hooks/useSSE.ts |
| UI | frontend/src/App.tsx, components/Sidebar.tsx, api/client.ts |

## Implementation sequence

1. Capture real check and status observations using the read-only
   probe below, including before/during/after a manually requested
   review when available. Check webhook delivery actions and IDs.
2. Implement the check-run model, migrations, handler, and storage
   with tests for duplicate/out-of-order events, completion-first,
   unknown app and absent PR associations.
3. Expose a dedicated API and SSE notification, integrate repository
   discovery and retention, add a paginated UI and tests.
4. Extend to legacy statuses. Validate metrics isolation, existing
   installations, both transports and security behavior.
5. Validate on the fork and submit one focused upstream PR.

## Read-only probe

Run from a GitHub CLI session with repository read access:

```sh
scripts/inspect-external-checks.sh OWNER/REPO PR_NUMBER
# Optionally inspect delivery metadata for an existing repository hook:
scripts/inspect-external-checks.sh OWNER/REPO PR_NUMBER HOOK_ID
# Optionally inspect selected fields from a specific delivery:
scripts/inspect-external-checks.sh OWNER/REPO PR_NUMBER HOOK_ID DELIVERY_ID
```

Hook inspection requires permission to read repository webhook deliveries.
The probe does not modify hooks, request reviews, or print full payloads,
headers, or tokens. Record multiple snapshots and compare IDs and status.
REST snapshots alone are not evidence of which webhook actions were emitted.
