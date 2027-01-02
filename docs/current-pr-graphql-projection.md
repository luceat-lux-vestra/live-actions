# Historical GraphQL-first projection prototype

**Historical prototype snapshot:** this document records the isolated initial
worker qualification before runtime integration. The current optional server,
shared reconciler, API and frontend design is documented in
[current-pr-runtime-projection.md](current-pr-runtime-projection.md).
The earlier integration checklist below is historical, not additional work
to repeat; actual production activation remains a distinct qualified step.

At that prototype stage, this local candidate adds an injected-reader worker and an admitted numeric
repository discovery query. It is not wired into the server, production
reconciler, HTTP API, frontend, or any deployment. No new database table
or historical observation is created. The separately qualified REST inventory
prototype remains a reference/fallback candidate, not a second running worker.

The authoritative population is exact current open PR HEADs within admitted,
authorized repository IDs. The database query enumerates retained numeric
check/status/review repository identities, with explicit capped/unknown
configured or name-only repositories. The worker resolves initial numeric IDs
and canonical names, pins opaque repository IDs, checks every nested repository
and commit, groups same-head PRs, and retains unknown fork/deleted head
associations. It never derives identity from a display name or an opaque
node ID's bytes. Samples are not atomic GitHub snapshots, and an admitted
inventory is not an account-wide view.

Use one fixed read-only selection builder, generated aliases and variables.
At most five aliases, initially one until actual primary points evidence.
Repository PR pages and exact current-HEAD rollup pages have independent
cursors; every page's total count, check/status subtotals, duplicate node IDs,
context keys and completion gates are validated. A null rollup, alias error,
missing/unknown node or contradictory pagination is not zero. A valid positive
source may remain separate from unknown scope. Explicitly distinguish complete
empty repositories from denied, partial, truncated and expired samples.
Bounds: 128 repositories, 256 distinct HEADs per repository, five pages of
100 nodes maximum per connection, 2,048 context nodes total per repository
generation, and 2 MiB response. No returned URL is followed. The query requests
no source, comment text, annotation content or mutation.

Check runs use opaque GraphQL node IDs; the documented REST-equivalent numeric
databaseId is not a reliable 64-bit CheckRun field. Commit status contexts are
separate. GraphQL app schema does not include owner, so the default
exclude-native classification requires a separately qualified app identity
and owner mapping, matching opaque app ID, numeric ID and slug. A recognized
native app without proven owner must not be excluded by slug alone; its
exclude-native count remains unverified. Explicitly completed/skipped native
GitHub Actions with verified app ownership can report a valid terminal
lifecycle even when two valid timestamps are reversed; timing is marked
unavailable and no duration, pending or running conclusion is inferred.
Other suppliers, unverified native ownership and non-skipped reversals stay
unqualified. Provider-only comments remain outside check/status counts. The
worker does not merge an API-only node into historical webhooks.

Freshness begins with the original generation request start, not the last
page. A pending generation may advance across logical turns within its TTL.
Any changed observed check/status high-water revision invalidates the prior
repository sample. Unknown or expired work yields bounded opportunities to
other repositories; complete samples can refresh ahead of expiry with spare
capacity. The immutable history and native metrics paths are not modified.
The worker owns its state; concurrent API publication must be implemented with
immutable snapshots and current database revision read-back before exposure.
Provider/repository filtered current active-row previews and UI labels are
separate follow-up, not part of this initial aggregate prototype.

The injected reader is passed an explicit remaining wire allowance and
must enforce it before delegation; actual dispatch counts including redirects
are debited. The caller retains the existing shared historical reserve,
wall-clock limit, cadence, spacing and native worker precedence. Do not
create another transport budget. Primary GraphQL points and REST core quota
must be accounted separately under one physical dispatch/secondary backoff.
Actual positive rate evidence, same-window nonincreasing remaining/maximum
observed cost, reserve floor and incompatible-limit latching constrain further
batching. Missing or unusable response evidence revokes expansion and permits only a
single cold bounded query in a later turn; known low reserve stops before a new dispatch. HTTP 200 RATE_LIMITED or
ABUSE_DETECTED errors (including null/missing data) return shared-stop, and ordinary alias failures are
scoped unverified. Impossible physical dispatch accounting returns an explicit
fatal accounting stop and marks the whole shared turn unavailable; the returned
allowance is conservative, not a verified observed count. The caller must not
reuse history reserve in that turn. Provider points are observed-cost planning evidence, not
a promise of the cost of the next operation. The existing production transport
must be adapted to enforce actual physical redirects, common rate-limit
backoff and proper GraphQL resource header accounting before any enablement.

## Tests and limits

The public one-HEAD parity pilot independently observed 60 check nodes and
five status contexts with all opaque IDs and states matching the bounded
REST latest-check/combined-status APIs; the sample was terminal-only and does
not establish general mixed/rerun or private token equivalence. GraphQL app
ownership was obtained from separate verified matching public REST metadata,
not inferred from the GraphQL app slug. Actual GraphQL native skipped rows
included twelve one-second timestamp reversals; REST receipt in that sample
proved membership/state/app parity, not timing parity. The committed
testdata is an anonymized typed shape fixture: every real numeric/opaque
repo, check, app and context ID/name is replaced, times are shifted, points
remaining/reset synthetic. Only cardinality, type/lifecycle/timestamp
relationships and app-owner classification are preserved. No gateway,
provider token, actual repository names or private data in the fixture.

Synthetic actual worker tests use 19 repositories with 10, 20 and 36
distinct current open HEADs, cold 1-alias then up to 5 per operation, and
physical mock dispatch accounting. All three cases reach complete typed
samples in 8, 10 and 13 injected dispatches, respectively, within 40 with
two history dispatches reserved. These are modeled dispatches, not measured
production capacity or points. Real fresh coverage depends on current
admitted inventory, current HEAD count, permissions, pagination, point and
wire quotas, and honest unknown/expiry handling.

A real SQLite fixture reproduces the previously measured population shape:
290 retained nonterminal observations (93 recent, 197 stale), 278 distinct
historical repository/HEAD groups over 19 repositories. Independent injected
open-PR inventory yields five running current checks (including a wholly
unseen check) and one pending commit-status context in seven mock dispatches.
Retained overview including active preview remains exactly equal before and
after, raw check count remains290, and no historical API verification,
commit status, native workflow run, admission receipt or completion is
created. No actual GitHub query is executed by these tests.

## Historical integration gates recorded at prototype qualification

- Choose GraphQL as the current projection only after the owner-authorized
  existing deployment token's read scope and actual multi-head mixed/rerun
  parity are qualified. No private source/permission expansion, arbitrary
  repo query or review invocation. Use REST reference if GraphQL is
  unavailable, not parallel periodic API clients.
- Wire the existing single reconciler's optional current-first/shared-history
  transport budget using the documented proof. Current inventory must run even
  when there are no legacy nonterminal observation candidates. Preserve exact
  history deferrals and bounded wide opportunities; a tiny reserve is not
  enough for all existing historical lookups.
- Add a separate current-PR API result and dynamic provider/repository
  filtering with completeness/unknown counts, oldest sampled time and current
  rows distinct from immutable history. Frontend integration follows the
  independent navigation candidate order; no UI fetch triggers provider
  traffic. Keep old per-observation verification and native metrics intact.
- Validate actual installed authority and independent native CI before any
  normal merge/deployment. Until then no operational fix is claimed.

Official schema references:
- https://docs.github.com/en/graphql/reference/repos
- https://docs.github.com/en/graphql/reference/pulls
- https://docs.github.com/en/graphql/reference/commits#statuscheckrollup
- https://docs.github.com/en/graphql/reference/checks
- https://docs.github.com/en/graphql/reference/apps
- https://docs.github.com/en/graphql/overview/rate-limits-and-query-limits-for-the-graphql-api
