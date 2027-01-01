# Current open-PR projection: optional backend integration

The current-PR GraphQL worker is wired to the existing single reconciler in
this candidate. It does not add a production data migration, a new service, a
parallel poller, credentials, or automatic enablement.

## Activation boundary

EXTERNAL_CURRENT_PR_GRAPHQL_ENABLED defaults to false. A deliberate true
requires the existing EXTERNAL_CHECK_RECONCILIATION_ENABLED and explicitly
configured read-only reconciliation token, and only the already configured
github.com origin. Other hosts retain legacy behavior until independently
qualified. The actual production token's GraphQL/Checks/Pull requests/Commit
statuses read coverage and mixed/rerun semantics must be qualified before
enabling the feature. The backend publishes a locally sampled GitHub API
projection, not proof of a provider review process heartbeat. No actual
production endpoint or token has been used in this candidate.

The new mode uses the existing physical wire cap, sequential pacing, wall
deadline, native-first order and shared secondary backoff. Exactly the fixed
read-only GraphQL POST to the trusted GitHub endpoint is admitted by the
optional adapter, with generated query/variables and no redirect following.
Actual GraphQL dispatches count against the same physical turn cap but do not
debit or change REST core quota observations. GraphQL primary point evidence
and same-window low-water reserve remain separate. On successful GraphQL
HTTP responses, point expansion requires independently typed body rateLimit
and single GraphQL-category limit/remaining/reset headers. Limits must
agree and actual reset timestamps must be within one second of each other
and the plausibility horizon; retain minimum remaining balance. A missing
or unusable source can only tighten known numeric bounds, cannot establish
a reset anchor, and revokes same-turn expansion. A contradictory pair
disputes an existing live window and preserves its conservative bounds.
Even HTTP 200 with an explicit exhausted GraphQL header stops the shared
turn and retains independently usable low-water evidence. The primary reset
extends the minimum shared stop only with a complete qualified header and no
contradictory typed body receipt; an unavailable body does not invalidate an
independently qualified header. While a qualified GraphQL
reset is still in the future, keep the first reset as a fixed anchor and the
latest qualified reset (at most one second from that anchor). Preserve the
lowest remaining balance, largest limit and maximum observed cost across
that overlap; a conflicting limit or larger reset discrepancy latches the
window as untrusted, and never enlarges the known reserve. A later matching
observation cannot clear that latch. Only a distinct new reset can restore
expanded authority after the prior qualified reset has elapsed. A live,
untrusted window may use one cold alias in a later turn only when the points
above reserve cover its retained observed cost; this does not restore
expansion. Body and exhausted-header reset timestamps share the existing
two-hour plausibility bound for the hourly GitHub primary rate window. A
farther body reset cannot establish or extend a qualified anchor, but its
typed remaining, limit and cost can still tighten an existing window. If
there is no live qualified anchor, retain the numeric bounds as untrusted
evidence for at most two hours locally, without treating that deadline as a
provider reset. Repeated implausible observations cannot extend that hold;
the first plausible actual reset carries its live numeric bounds forward.
Absent or expired evidence may still use a bounded cold discovery.
Shared HTTP 403/429
rate-limit evidence, explicit Retry-After or GraphQL HTTP 200 rate errors
stop the shared turn. These GraphQL rate-limit and explicit-hint refusal
paths use the same shared external clock and preserve at least the minimum
stop, even if category headers are unusable. Independently qualified header
quota bounds survive typed body refusal, explicit retry guidance, HTTP
failure, or unavailable body; these constrain future cold dispatches without
authorizing expansion or publishing alias data from a refused response. A single valid Retry-After
seconds value or a complete qualified exhausted GraphQL reset may extend but
never shorten that window; a contradictory typed body or unrelated reset
header cannot authorize the primary extension.
Unusable
response evidence revokes expansion; an omitted or null requested
rateLimit object invalidates batch alias qualification as well. Missing or
null required quota fields inside an otherwise present object do not replace
known quota or establish exhaustion. Independently qualified aliases may
still be published, but only a later bounded cold query can recover expansion;
explicit low-water evidence continues to stop dispatches. Impossible physical
accounting invalidates the whole turn. An unknown or exhausted GraphQL quota
never leads to a new token or unconstrained extra worker.

Current open-HEAD work precedes ordinary retained-history work. Keep a
bounded four-request history reservation (when the total can reasonably
support it), and preserve full-width opportunities for deferred exact legacy
work; very small usable REST allowances alternate whole current/history turns.
If current work exhausts the shared wall before usable history can dispatch,
the next usable sweep offers history one entire turn, even without a prior
deferral. The promise settles on an actual historical wire or a completed
scan with no remaining eligible work. A reserved turn that cannot dispatch
and cannot complete its scan retains the promise but yields one current
opportunity before retrying, so neither lane is indefinitely excluded.
This does not override shared backoff or the REST quota floor.
When the REST allowance falls below two, the independent GraphQL lane can
use at most ten physical dispatches under the same pacing/wall/backoff cap,
with no legacy dispatch or REST debit. Deferred history remains available
when REST capacity returns. An ordinary dispatched refusal or oversized
response stops the current turn and rotates the affected repository behind
other eligible work before a later retry. These bounds may reduce complete
current coverage and are reported as unknown/incomplete.
The current inventory also runs when zero legacy check identities are
retained. The legacy and native paths are unchanged in meaning: no current
API row is written as a synthetic observed event, completion, workflow metric
or EP notification.

App owner classification uses recent admitted local numeric app-ID evidence
with nonconflicting slug and owner. The only owner metadata used for native
exclusion is the existing native GitHub Actions predicate; no provider
roster, guessed slug-only ownership or new app API calls. The GraphQL app
numeric ID and exact slug must match admitted ownership. Unrelated app
metadata changes do not invalidate native ownership proof. Changed or
expired native ownership evidence invalidates completed check coverage until
reacquired. Independently qualified status-only samples may survive that
reset at their exact admitted repository revision and original age. During
normal or ownership-recovery refresh, newly accepted contradictory repository
or PR/HEAD population evidence invalidates both old lanes. Contradictory HEAD
check/status totals or rows invalidate their affected prior lane; explicitly
invalid HEAD evidence invalidates both. The next bounded-turn immutable
publication reflects those removals before any unfinished generation can
qualify, retaining only consistent prior lanes at their original age. A
superseding completed sample or original TTL expiry also retires old evidence.
Ordinary whole-request refusal supplies no replacement evidence. Exact
terminal native skipped row timing exception is as in the
independently reviewed source prototype: identity/lifecycle only, timing
unavailable, no duration. The timing-unavailable count is scoped to the
selected app/native check population.

## Read API and filters

GET /api/external-checks/current-prs uses the same origin/CSRF middleware as
existing dashboard read APIs. Existing summary/history/verification formats
are untouched. It accepts repository_id (0 all), app_id (0 all, -1
unidentified), and include_native (default false). The app ID filter applies
to CheckRuns, not to APIs with status context names. The response includes:

- enabled, as_of and freshness_seconds;
- independent checks and commit_statuses coverage: running/pending/terminal
  counts, expected/fresh/unknown repository counts, known/fresh HEAD counts,
  truncated scope and oldest sample (null until known), and complete;
- bounded active check and pending-status preview rows; current provider
  choices observed in qualified sources, not a static list;
- current numeric repository choices from the entire admitted scope, including
  review-only identities absent from legacy options. New projection option and
  preview database IDs are exact decimal strings; opaque node IDs stay opaque.

Complete=false means the displayed sample is not proof of absence; even a
numeric zero is unknown/partial, and the UI must not represent it as an exact
live current count. A real empty repo is an explicit complete inventory
sample. Coverage is within the admitted/configured numeric repository scope;
it is not an exhaustive organization inventory. The status contexts partition
is independent of check-native exclusion and app filtering. The API cannot
request GitHub: it reads an immutable completed-generation publication and
fresh bounded local inventory revision/ownership read-back. A newly admitted
observation invalidates the affected sample on the next API read; the age
is the original request start, not the most recent page. There is no new raw
webhook storage. The new read query has the same per-request five-second
deadline; actual deployed database load should be measured before enabling
frequent UI refresh. Browser reads must not cause provider polling.

The frontend composes with the integrated navigation contract without
changing routing, including functional URL-derived updates and transient
history restoration. A primary Current open-PR panel renders
qualified sampled counts only while complete and fresh. Partial nonzero
counts are observation-time samples, not live lower bounds; partial
zero/disabled/refusal/expiry are unknown. Current
checks and commit statuses remain separate, with the latter never assigning a
review provider or running state. The existing retained reconciliation, raw
history and observed preview stay explicitly labeled and unchanged in meaning.
Repository/app/native filters retain exact fragment identities; native check
status and status-context/native state text filters apply to retained history.
Current app and repository options are combined by exact ID with legacy choices;
unsafe legacy numbers are not promoted to a new identity. Existing local refresh
coordination aborts superseded requests and expiry is also enforced locally
without any provider polling. Client freshness uses conservatively accumulated
monotonic and wall-clock elapsed time from request start; local wake events
and a bounded timer re-evaluate expiry, without reviving an expired generation.
Only the local current projection endpoint is read; old or malformed API
responses do not substitute a live zero.

## Actual local qualification

Integrated mock HTTP transport and real temporary SQLite use the same
reconciler sweep method as runtime. A synthetic 19-repo/278-historical-HEAD
history with 290 retained nonterminal rows (93 running, 197 stale) produces
five independent current API-running heads and one status-context pending.
Seven actual GraphQL mock POSTs + 32 legacy REST GETs remain within one
39-dispatch shared turn. REST core is debited only for the 32 actual GETs.
Exact raw summary/active preview unchanged, no added retained observations,
legacy verifications, native runs or admission receipts in the denied-history
fixture. API reads dispatch zero additional provider requests. A newly
admitted revision immediately invalidates selected repo sample while another
repository stays qualified. Native readable empty repository remains covered
even when legacy check population is absent.

Additional actual integrated tests: HTTP 200 no-data rate error, HTTP429,
fixed GraphQL POST redirect refusal, two-dispatch current/history whole-turn
alternation with one exact independently stored legacy verification and no
raw alteration, dynamic admitted owner conflict invalidating check coverage
without erasing independent status context sample, optional config rejection
and endpoint response validation. Existing legacy/native affected package
regression is required and unchanged when feature disabled. Tests use no real
API calls or credentials.

This is an opt-in local implementation, not an activation approval. Actual
multi-HEAD provider parity and deployment authority/read scope, ordinary
review and native CI are remaining gates. The normal default remains OFF.
