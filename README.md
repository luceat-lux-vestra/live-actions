[![GitHub Actions](https://img.shields.io/badge/GitHub-Actions-blue?logo=github-actions)](https://github.com/features/actions)
[![Go](https://img.shields.io/badge/Go-1.24+-blue?logo=go)](https://golang.org/)
[![Docker](https://img.shields.io/badge/Docker-Container-blue?logo=docker)](https://www.docker.com/)

# Live Actions - GitHub Actions Monitoring 🚀

Real-time monitoring for GitHub Actions workflows and runners. A single self-contained binary.

## What this fork changes

This integration branch builds on [upstream Live Actions](https://github.com/gateixeira/live-actions). The binary and Docker quick-start links below point to upstream releases, not builds of this branch.

- **Separate external signals from runner activity.** View GitHub check runs, commit statuses, and review bot activity without mixing them into native workflow counts. These are webhook observations, not verified provider executions.
- **Repair stale native workflow runs and jobs after missed completions.** Disabled by default, optional reconciliation uses separate read-only GitHub access to update matching local run and [job rows](https://github.com/luceat-lux-vestra/live-actions/pull/14) after GitHub confirms completion. Native reconciliation does not change external check runs, commit statuses, review activity, unseen events, or historical samples. External check API verification is a separate optional snapshot.
- **Keep idle streams alive between heartbeats.** The [SSE fix](https://github.com/luceat-lux-vestra/live-actions/pull/16) bounds each frame write instead of expiring the stream while idle. The regression covers later heartbeats and a fresh count snapshot after reconnect.
- **Run natively on ARM64 Android/Termux.** The [operator runbook](docs/android-native-deployment.md) covers building, staging, manual cutover, health and dashboard checks, and rollback. Merging to this branch does not deploy to a device.

## Overview

**Live Actions** provides real-time monitoring and analytics for GitHub Actions workflows. It works with GitHub Enterprise Cloud and Server at Enterprise, Organization and Repository levels.

### 🎯 **Core Features**

#### **📊 Interactive Dashboard**
- Live visualization of runner demand with historical charts
- Configurable tracking for GitHub-hosted vs self-hosted runners
- Visual status for queued, running, completed, and failed jobs

![Dashboard](images/dashboard-v3.png)

#### **📋 Workflow Runs Management**
- Complete history of recent workflow executions with pagination
- Click to view individual job information for each workflow run
- Real-time status updates (queued, in_progress, completed, failed)

![Workflows](images/workflows-v3.png)

#### **🔴 Failure Analytics**
- Failure rate tracking with total failures, cancellations, and failure percentage
- Failure trend chart showing failures, successes, and cancellations over time
- Top failing jobs table ranked by failure count with direct links to GitHub

#### **🏷️ Runner Labels**
- Primary-label demand breakdown, grouping each labelled job once by its first recorded runner label (e.g., `ubuntu-latest`, `self-hosted`)
- Job volume chart by label over time to identify demand patterns
- Label summary table with total jobs, current running/queued counts, and average queue time

#### **⚡ Runner Analytics**
- Monitor workflow queue times and peak demand periods; dashboard duration averages exclude skipped jobs, inferred stale completions and reversed timestamps. Queue averages also exclude missing creation evidence without discarding valid measured runtime. New native job and run timestamps are stored in UTC when representable in RFC3339; offsets that cross the four-digit UTC year range retain their valid local representation. Legacy time fields unparseable by SQLite remain unqualified for time-window analytics and age-based cleanup; existing data is not rewritten. Native runs and jobs sort by known creation instants (jobs by attempt first); unknown legacy creation times sort last within that group, with ID tie-breaking

#### **📡 Prometheus Metrics**
- `/metrics` endpoint for integration with existing observability platforms
- Job conclusions counter (`github_runners_job_conclusions_total`) for failure rate alerting
- Per-label demand gauges (`github_runners_jobs_by_label`) for runner pool monitoring
- Per-label queue duration histogram (`github_runners_queue_duration_seconds`) for queue time alerting
- Compatible with Datadog, New Relic, Splunk, and cloud monitoring services

## Quick Start

**Trusted operator UI:** The dashboard, read APIs, SSE and metrics are not authenticated by the application's origin/CSRF checks. For non-public repository data, keep these routes private or behind an authenticated reverse proxy; expose only the signature-validated webhook intake to GitHub. Do not publish the entire listener through a tunnel or a public Docker port. See [SECURITY.md](SECURITY.md).

### Option 1: Download Binary

Download the latest release for your platform from the [Releases](https://github.com/gateixeira/live-actions/releases) page.

```bash
# Set your webhook secret and run
export WEBHOOK_SECRET=$(openssl rand -hex 32)
./live-actions
```

> **macOS users**: If you see _"live-actions-darwin-arm64" can't be opened_, run:
> ```bash
> xattr -d com.apple.quarantine ./live-actions-darwin-arm64
> ```

Open `http://localhost:8080` in your browser to access the dashboard.

### Option 2: Docker

Set `WEBHOOK_SECRET` in your shell first, as described in the webhook configuration below. Pass the existing environment variable to the container:

```bash
docker run -p 8080:8080 \
  -e WEBHOOK_SECRET \
  -v live-actions-data:/app/data \
  ghcr.io/gateixeira/live-actions:latest
```

## Accessing the UI

Once the application is running, open **`http://localhost:8080`** (or your configured port) in a browser. The integration build exposes four primary views:

- **Dashboard** — Metrics cards (running, queued, avg queue time, peak demand), historical demand chart with period filters, and a paginated workflow runs table with expandable job details.
- **External Dashboard** — Webhook-observed check runs, commit statuses, and review activity, kept separate from native runner metrics. Observed pending and stale check counts are not live provider execution counts.
- **Failure Analytics** — Summary cards (total failures, failure rate, cancellations), failure trend chart over time, and a ranked table of top failing jobs with links to GitHub.
- **Runner Labels** — Current demand cards per active runner label, job volume chart by label over time, and a summary table with per-label totals and average queue times.

The UI updates in real time via Server-Sent Events — no manual refresh needed.

## Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `WEBHOOK_SECRET` | *(required)* | Secret for GitHub webhook validation |
| `PORT` | `8080` | Server port |
| `BIND_ADDRESS` | *(unset; wildcard)* | Explicit loopback or global-unicast IPv4/IPv6 literal (including private IPv4 and unique-local IPv6), e.g. `127.0.0.1` for a same-host reverse proxy. Hostnames, wildcard/unspecified, link-local, multicast, IPv4 broadcast, zoned or IPv4-mapped addresses and address:port forms are not accepted. Explicit binding requires a decimal `PORT` (1–65535 in production). Invalid or unavailable explicit endpoints fail startup before database migration, without fallback. |
| `DATABASE_PATH` | `./data/live-actions.db` | SQLite database file path |
| `LOG_LEVEL` | `info` | Log level (debug, info, warn, error) |
| `ENVIRONMENT` | `development` | Environment (`development` or `production`) |
| `TLS_ENABLED` | `false` | Enable HTTPS cookie flags |
| `DATA_RETENTION_DAYS` | `30` | How long to keep historical data |
| `CLEANUP_INTERVAL_HOURS` | `24` | How often to run data cleanup |
| `WEBHOOK_TRANSPORT` | `http` | How webhooks reach the app: `http` (public endpoint) or `websocket` (relay, no public endpoint needed) |
| `GITHUB_TOKEN` | *(required for `websocket`)* | Token with `admin:repo_hook` (per-repo) or `admin:org_hook` (per-org) scope. `gh auth token` works. |
| `GITHUB_REPO` | | `owner/repo` to subscribe to. Mutually exclusive with `GITHUB_REPOS`, `GITHUB_ORG`, and `GITHUB_ENTERPRISE`. |
| `GITHUB_REPOS` | | Comma-separated `owner/repo` values for multiple repository subscriptions. Mutually exclusive with `GITHUB_REPO`, `GITHUB_ORG`, and `GITHUB_ENTERPRISE`. |
| `GITHUB_ORG` | | Org login to subscribe to. Mutually exclusive with `GITHUB_REPO`, `GITHUB_REPOS`, and `GITHUB_ENTERPRISE`. |
| `GITHUB_ENTERPRISE` | | Enterprise slug to subscribe to. Mutually exclusive with `GITHUB_REPO`, `GITHUB_REPOS`, and `GITHUB_ORG`. See enterprise caveat below. |
| `GITHUB_EVENTS` | `workflow_run,workflow_job` | Comma-separated event types for the WebSocket subscription (use `*` for all). |
| `GITHUB_HOST` | `github.com` | GitHub host. Use your `<customer>.ghe.com` subdomain for Enterprise Cloud with data residency, or your GHES hostname for GitHub Enterprise Server. |

Binding to a non-loopback address can expose the backend directly to reachable
peers; it is not an authentication or network-isolation control. For a
same-host trusted reverse proxy use loopback, and otherwise independently
prevent direct access as required by [SECURITY.md](SECURITY.md).

### Optional workflow run and job reconciliation

By default, Live Actions continues to operate using webhooks only. If a
completion delivery is lost, an old run can remain non-terminal.
To repair such runs using GitHub's authoritative state, configure:

| Variable | Default | Description |
|----------|---------|-------------|
| `RUN_RECONCILIATION_TOKEN` | unset (disabled) | Separate read-only GitHub token with Actions read permission for monitored repositories |
| `RUN_RECONCILIATION_INTERVAL_MINUTES` | `15` | Interval between bounded reconciliation sweeps |
| `RUN_RECONCILIATION_MIN_AGE_MINUTES` | `60` | Minimum age of the stored run update or local job update (with creation/start fallback) before querying GitHub; inferred stale jobs are eligible immediately |

The service checks up to 20 eligible runs and 20 eligible jobs per sweep, starting at startup. Both scans share the same API rate-limit backoff.
The run scan captures the maximum run ID, and the job scan captures the maximum
job ID. Continuous arrivals cannot indefinitely postpone revisiting older records.
It uses the configured `GITHUB_HOST` and validates stored run URLs against
that host. Repository rename or transfer redirects are followed only within
the original HTTPS API origin, up to three redirects per request.
Nonterminal responses, missing records, and API failures do not
invent a completed status. A confirmed completion updates a local row only if
its ID, nonterminal status, attempt, repository, stored update and creation timestamps, and run URL
still match the selected snapshot. The authoritative completion must not be
older than the stored update (or creation time when missing). It also restores
the run start time if supplied and emits the existing workflow SSE update.
No extra API calls occur without the separate reconciliation token, even
when the WebSocket transport is configured.

Job reconciliation checks aged waiting, requested, queued and in-progress jobs
and locally inferred stale jobs, including children of completed runs and jobs
without a parent record. It validates modern and legacy job links (or the
parent run link when the job link is absent), derives the API job ID from the
stored identity, and requires matching response job/run IDs and a real
completion conclusion and timestamp. Explicit attempts must not conflict.
If GitHub omits the attempt, the existing attempt is preserved, including
unknown (0); the parent's latest attempt is never assigned to a job.
Missing jobs (HTTP 404) are retried after a one-hour bounded in-memory
cooldown, or immediately after a candidate snapshot changes. Only an unchanged
local snapshot can be repaired. Valid delayed completion
webhooks can also repair stale jobs. Local cleanup is not a GitHub conclusion.
Current counts and future snapshots reflect repairs; historical time-series
samples and process-local counters are not backfilled. Existing run
identity remains run ID, with the latest known attempt persisted. Higher known
attempts may supersede earlier terminal states; lower or missing attempts cannot
overwrite a known attempt. Existing rows have unknown attempt (0), and reopening
a legacy terminal row requires an explicit rerun number and a strictly newer
native update timestamp. Per-attempt history and job grouping are unchanged.
Confirmed repository names and validated run URLs are refreshed on reconciliation.

### Webhook transport diagnostics

Failed request-body reads are reported before HMAC validation and durable
admission. The structured reason, elapsed time, byte counts, context state,
bounded event hint and canonical UUID delivery hint (if any) help correlate
proxy and GitHub delivery timeouts. These hints are unverified, not admission
receipts. The diagnostic counters and histogram have bounded labels:
`live_actions_webhook_body_read_failures_total` and
`live_actions_webhook_body_read_duration_seconds`. The duration histogram has
only `outcome="success"` and `outcome="failure"`; the failure counter retains
the bounded reason and event-hint breakdown. No request body, raw
transport error, signature, arbitrary header or peer address is emitted.
The existing HTTP limits, signature validation, response codes and timeout
policies are unchanged.

### Optional external check API verification

`EXTERNAL_CHECK_RECONCILIATION_ENABLED` defaults to `false`. Enabling it
requires an already configured read-only `RUN_RECONCILIATION_TOKEN` with
repository **Checks: read** and **Pull requests: read** permissions in addition
to its existing Actions read permission. Without PR read permission, check API
evidence can still confirm completion, but nonterminal PR scope remains unknown.
The service never uses webhook or provider credentials for this purpose. Do not
broaden existing permissions without operator review.

The same worker checks nonterminal, unambiguous external observations without
waiting for the native run minimum age, after the native run/job sweeps, sharing
API origin validation and rate-limit
backoff. Each external sweep defaults to at most ten delegated HTTP transport
dispatches, including allowed same-origin redirects. Trusted, current REST
core rate-limit headers from ordinary reconciliation responses can permit up
to 40 sequential dispatches for a cadence of at least 15 minutes. The expanded
sweep is limited to a 55-second context and one dispatch/second, reserves at
least 100 requests or 20% of reported core quota, and spreads remaining quota
across the reset window. Missing, invalid, expired or non-core headers revoke
expansion; incompatible limits in the same reset window also revoke expansion until reset. Each delegated response or no-response failure is charged once. Lower quota evidence tightens the started sweep’s effective cap without ever adding capacity; a no-response failure revokes expansion for that sweep; a known lower reserve may reduce the bound to zero. No separate
quota probe, provider invocation or increased credentials are needed. The budget counts calls
to the underlying `http.RoundTripper`, not individual wire attempts: Go may
transparently retry a refused HTTP/2 stream or a graceful connection shutdown
within the original request timeout. A positive response must match the
repository ID, check ID, app ID, commit SHA and canonical API link. A renamed
or transferred repository is verified only when GitHub's response matches its
stored stable ID; the check lookup then uses the validated current name.
Failed or inaccessible lookups do not invent a result. Non-rate-limited failures use a
bounded (1,024 entries), process-local one-hour cooldown for the unchanged
observation revision; restarting the service clears it. Diagnostic logs
identify the lookup stage, safe reason and HTTP status when available without raw transport
messages, including non-rate-limited PR-scope denials that preserve a valid check snapshot.
Within one sweep, successful exact repository-ID/name validation and bounded
PR pages are reused; multiple candidate IDs for the same repository/head
can share a single bounded commit check-runs page with filter=all. Only exact
positive ID/app/head/link matches with valid status evidence can use the batch;
missing, duplicate or malformed entries use individual GETs, never inferred
absence. Each ordinary sweep reserves approximately half of the transport
dispatches for the historical cursor, using a separate priority lane that ranks at most a four-times-cap eligible shortlist across repositories (the independent historical cursor covers identities beyond it), for recently received
or previously current/open-head checks; the priority lane sees newer arrivals
even while historical pagination is in progress. Fresh current snapshots are
eligible after the reconciliation interval; API terminal and obsolete,
unassociated or unknown-scope snapshots are rechecked after at least 24 hours and one hour respectively. Confirmed terminal rechecks use a separate cursor, at most one from idle capacity, not the active priority/history lanes. They may remain last-confirmed during sustained active load. Expired
terminal/obsolete evidence remains visible as last-confirmed only, not current
absence of activity. Any identity exhausting a partial slice, including
leftover historical budget, is assigned a full-width opportunity in one of two bounded
lane-specific exact-revision deferral slots. A slot is revalidated before any
full attempt and is cleared on newer revision, completion, retention/eligibility
expiry or a fresh verification. Oldest pending slot gets the whole current sweep
cap; it cannot be overwritten or duplicated by a later arrival. A wide sweep
ends after that one attempt, and history-only wide turns alternate with a
normal recent/current priority opportunity (if priority consumes zero requests,
history can use the otherwise idle full cap). Of budget-exhaustion outcomes,
only actual full-cap exhaustion cools the revision and allows subsequent
identities to progress. A partial wall-clock deadline gets the same exact wide opportunity; a full-width wall-clock deadline has a separate short cooldown and does not claim the transport dispatch budget was reached. For repositories with several candidate heads, a shared open-PR page can provide an exact positive current-head match first. Incomplete or negative results still require the same association checks. The first bounded commit-associated PR page (at most
ten entries) supplies base repository ID, PR number, open/closed state and
current head SHA, and merge-state evidence when available. Only a positive current open head match is eligible for
running/pending; closed/superseded requires a complete nonempty associated page
and a separate complete negative open-head page (the commit-association API can
omit open PRs for default-branch commits). No pagination is followed. Missing,
malformed, inaccessible or incomplete negative evidence stays unverified.
A merged PR association alone does not identify a check as PR work: only
merged associations are treated as unassociated, and mixed merged and obsolete
associations remain unknown unless a current open head is proved. A closed PR
with omitted merge-state evidence is also unknown; only explicit null means
not merged. Legacy obsolete snapshots missing that evidence are unverified on
read without changing the retained snapshot.
Unknown PR scope also cools down for one hour per revision. An intervening
webhook observation invalidates the prior verification, even at the same
receipt millisecond.

Verified snapshots are retained in a separate SQLite table, expiring with
their observed identity. The protected read-only API
`GET /api/external-checks/:repository_id/:check_run_id/verification`
returns the snapshot, its verification timestamp and the next recheck
eligibility time, or null when disabled or unverified. It never makes a
GitHub request on behalf of the caller. The dashboard offers a one-row API
snapshot inspector in the nonterminal preview
and observed check table. It retains the separate observed state, status and
verification provenance, distinguishing recheck eligibility from expiry after
two intervals. Both preview
and history rows require exact representative observation ID, monotonic revision
and final receipt-time provenance before displaying a matching API snapshot.
Webhook history, observed check counters, historical samples, native run/job
metrics, commit statuses and review evidence are
unchanged. A verification timestamp is not a provider heartbeat.

The overview has a separate **Reconciled checks (GitHub API)** partition of
retained nonterminal observations when verification is explicitly enabled.
Only exact current-revision API snapshots at most two reconciliation intervals
old contribute to current categories; expired terminal, nonterminal and obsolete snapshots are retained and labeled separately. API-completed checks and checks whose only associated PRs are
closed/superseded do not count toward running or pending. A fresh exact API status with unproven PR scope has its own running/pending category, never open-PR activity. Missing or invalid exact-revision evidence, including legacy obsolete records without proven merge state, remains unverified; expired evidence does not count as current. Counts are partial (checks never observed locally are not included; bounded quota-aware dispatches may cover only some identities) and pending is never
running. Disabled/failed summaries show unavailable, rather than a misleading
zero. The older observed cards, retained history and native metrics are
unchanged; API snapshots do not synthesize webhook receipts, CI-end events,
provider actions or notifications. Successful writes invalidate the dashboard
cache/SSE view only.

## Review activity

Review classification uses the ordered declarative registry in [models/review_activity_rules.yaml](models/review_activity_rules.yaml). The bundled registry is the default. Set `REVIEW_ACTIVITY_RULES_FILE` to the path of a complete replacement YAML registry and restart to change rules without rebuilding. Invalid files fail startup; rules are loaded once, not hot-reloaded. Comment rules declare actor type, optional exact logins, event/action, optional exact body/header/standalone marker/reply prefix and the evidence label. Submitted-review alias rules must use actor_type: Bot, a nonempty exact actors list, event: pull_request_review, actions: [submitted], provider, and kind: review_published; omit mode and all body selectors. First matching rule wins. Put provider-specific rules before generic fallbacks. A standard submitted bot review is publication evidence even when the bot is not registered or a replacement rule file omits it (its actual actor login is displayed). See [architecture decision](docs/adr-external-evidence-architecture.md). Qodo progress and review headings are classified only for its verified webhook actor; PR summaries and arbitrary comments are not review completions. Multiple observed signals can belong to one review execution, so counts are evidence counts, not distinct execution counts.

The Review activity tab records recognized standalone review commands and
observed bot progress, published reviews, rate-limit notices and explicit failures from PR
comments and submitted reviews. Subscribe to `issue_comment` and
`pull_request_review` in addition to existing events. No extra API token or
review bot modification is required. The view shows timestamped evidence,
not an authoritative execution status: responses are not attributed to
individual requests, review publication does not mean the code passed, and
unrecognized provider messages remain unknown. Generic preparation and unmarked failure messages are
shown with an unclassified provider and the actual bot actor. No historical backfill.
Shared /review and /review -i commands are classified as Unclassified requests, not as PR-Agent or Qodo executions. Only classified metadata is retained in the review activity table, under
the existing retention policy; comment bodies do not enter the spill queue.
WebSocket ingestion distinguishes queue saturation (`ws_queue_full`) from other
unavailability (`ws_unavailable`), including synchronous persistence failures.

## External Dashboard

Commit statuses have separate latest-publication counters (including stale pending). Review activity shows a rolling 24-hour evidence count and latest observed signals by repository, PR, provider classification and actor. Neither is a verified execution count or added to check-run totals.

The External Activity chart shows observed check completions and native failure conclusions over a selectable period (1h, 1d, 1w, 30d). Average timestamp duration is calculated only from valid non-skipped start/end pairs, with sample counts. Missing timestamps and webhook history are not reconstructed. The chart does not represent provider runner demand or concurrent executions.

The Check overview counts retained check identities across the selected repository and app, independently of table pagination. Observed running and pending counts are not verified provider execution counts. Aged nonterminal observations are marked stale using the independent `EXTERNAL_CHECK_STALE_HOURS` setting (default 24). Unknown or ambiguous nonterminal observations are excluded from running. Commit statuses and review activity remain separate evidence views; they are not added to these counts.

The External Checks page displays observed GitHub Check Runs and legacy commit
statuses independently from the workflow dashboard. No provider-specific
credentials or integrations are required beyond the GitHub webhook setup.
Enable **Check runs** and **Statuses** in the repository/organization webhook,
or include `check_run,status` in `GITHUB_EVENTS` for the WebSocket transport
alongside `workflow_run,workflow_job`. Existing subscription defaults do not
change. The view starts collecting after subscription; historical backfill is
not included. Observed state is not a live query of a provider, and a missed
delivery can leave an old status visible until a later observation or retention
cleanup. The existing `DATA_RETENTION_DAYS` policy also applies to these records.

## GitHub Webhook Configuration

1. **Generate a secure webhook secret**:
   ```bash
   openssl rand -hex 32
   ```

2. **Set the secret in your environment** (paste the generated value when the command is waiting for input, then press Enter):
   ```bash
   read -r -s WEBHOOK_SECRET
   export WEBHOOK_SECRET
   ```

3. **Configure the GitHub webhook**:
   - Payload URL: `https://your-domain.com/webhook`
   - Secret: Use the secret from step 1
   - Events: Select "Workflow jobs" and "Workflow runs" under "Individual events"
   - Active: ✅ Enabled

### **Local Development with ngrok**

For local development with public or synthetic test data only. The following tunnel exposes the entire unauthenticated dashboard; do not use it with nonpublic repositories or retained private metadata. For production, expose only the signed webhook route and protect all read routes as described in [SECURITY.md](SECURITY.md).

```bash
# Start the app
make run

# In another terminal, expose via ngrok
ngrok http 8080
```

Update your GitHub webhook URL to the ngrok HTTPS URL (e.g., `https://a1b2c3d4.ngrok.io/webhook`).

### WebSocket transport (no public endpoint)

If the app runs somewhere GitHub can't reach (behind NAT, on a laptop, in a
private VPC), set `WEBHOOK_TRANSPORT=websocket` and the app will subscribe
to GitHub's relay over an outbound WebSocket connection. This mirrors the
approach used by the [`gh webhook`](https://github.com/cli/gh-webhook) CLI:
on startup a temporary webhook is created on the target repo or org with
`active=false`, the relay is dialed over `wss://`, the hook is activated,
and deliveries arrive as JSON frames on the open connection. The HTTP
endpoint is not registered when this mode is enabled by the operator on the
GitHub side, but the app keeps `POST /webhook` available either way so you
can still send manual replays from `curl`.

**Quick start (per-repo):**

```bash
export WEBHOOK_TRANSPORT=websocket
export GITHUB_TOKEN=$(gh auth token)   # needs admin:repo_hook scope
export GITHUB_REPO=owner/repo
export GITHUB_EVENTS=workflow_run,workflow_job
make run
```

**Per-org:**

```bash
export WEBHOOK_TRANSPORT=websocket
export GITHUB_TOKEN=$(gh auth token)   # needs admin:org_hook scope
export GITHUB_ORG=my-org
make run
```

**All repositories in a personal account:**

Personal accounts do not have an account-level webhook, so the app creates one
temporary WebSocket subscription per repository. The token must be able to list
your repositories and manage repository webhooks on each one.

```bash
export WEBHOOK_TRANSPORT=websocket
export GITHUB_TOKEN=$(gh auth token)
export GITHUB_REPOS=$(gh repo list --limit 1000 --json nameWithOwner --jq '[.[].nameWithOwner] | join(",")')
make run
```

The subscriptions are removed on graceful shutdown. Only workflow events
received while the app is running are stored; historical runs are not
backfilled automatically. Configured repositories appear in the repository
filter immediately, even before their first workflow event.

**Per-enterprise:**

```bash
export WEBHOOK_TRANSPORT=websocket
export GITHUB_TOKEN=$(gh auth token)   # needs manage_webhooks (or site_admin) scope
export GITHUB_ENTERPRISE=my-enterprise
make run
```

> **Note on enterprise mode:** the upstream `gh webhook` CLI only supports
> repo and org hooks; enterprise support here uses the same protocol against
> `POST /enterprises/{slug}/hooks` but the relay (`webhook.gh.io`) is not
> known to be exercised at the enterprise level. It may or may not return a
> usable `ws_url` depending on whether your account has the feature enabled
> at that scope. Test in a non-critical environment first.

**Caveats:**

- The relay endpoint (`webhook.gh.io`) is GitHub-managed and undocumented;
  the protocol can change without notice.
- Each subscription is single-subscriber: only one process at a time can
  consume a given hook's WebSocket stream.
- Per-frame HMAC verification is skipped because the relay itself is
  authenticated by `GITHUB_TOKEN` at connection time.
- The temporary hook is best-effort deleted on graceful shutdown. A hard
  kill (`SIGKILL`, OOM) will leak the hook in the repo or org settings;
  delete it manually under *Settings → Webhooks* if that happens.
- Deliveries arriving over WebSocket are not visible in GitHub's "Recent
  Deliveries" UI as redeliverable, since the hook stays inactive between
  reconnects.
- Durability applies only to deliveries successfully admitted locally
  (HTTP/relay 202 persisted), not every source event. During shutdown the
  shared admission gate closes before HTTP drain; otherwise admissible
  relay frames dispatched locally after closure return 503 and are **not**
  accepted (the subscriber sends that ACK if its connection remains writable).
  The relay's
  redelivery contract for that response is undocumented and unverified;
  do not assume these frames will return. Closing or deleting the
  temporary hook earlier does not establish source-event continuity.
  Qualify any required shutdown/reconnect recovery separately: see
  [durable admission limits](docs/durable-webhook-admission.md).

## API Endpoints

| Endpoint | Description |
|----------|-------------|
| `GET /` | Dashboard UI |
| `GET /healthz` | Health check |
| `GET /metrics` | Prometheus metrics endpoint |
| `GET /events` | Server-Sent Events for real-time updates |
| `POST /webhook` | GitHub webhook receiver |
| `GET /api/analytics/failures?period=` | Failure analytics (hour, day, week, month) |
| `GET /api/analytics/labels?period=` | Per-label demand breakdown |

## Architecture

Live Actions is a single Go binary with all assets embedded:

- **Database**: SQLite (stored at `DATABASE_PATH`, default `./data/live-actions.db`)
- **Frontend**: React + Tailwind (embedded via `go:embed`)
- **Metrics**: `/metrics` endpoint for external Prometheus scraping; charts powered by internal SQLite snapshots

No external services required.

## Development

```bash
make build    # Build frontend + Go binary
make run      # Run the application
make test     # Run tests
make lint     # Run linter
make clean    # Clean build files
```

## 🔥 Live Actions vs GitHub's Built-in Metrics

While GitHub offers [Actions Usage Metrics](https://docs.github.com/en/enterprise-cloud@latest/organizations/collaborating-with-groups-in-organizations/viewing-github-actions-metrics-for-your-organization), Live Actions provides **real-time operational monitoring**:

| Feature | GitHub's Metrics | Live Actions |
|---------|------------------|------------------|
| **Job Status Tracking** | Completed job analysis | **Live job status** (queued → in_progress → completed) |
| **Update Frequency** | Periodic reporting | **Instant updates** as jobs change state |
| **Queue Monitoring** | Retrospective queue times | **Real-time queue tracking** and demand spikes |
| **Failure Analytics** | Basic counts | **Failure rates, trends, and top failing jobs** |
| **Runner Label Demand** | Not available | **Per-label demand breakdown and queue times** |

## Limitations

- **Metrics Reconciliation Delays**: Slight delays possible due to webhook processing.
- **GitHub Webhook Reliability**: GitHub may occasionally fail to send events for completed workflow runs.
- **Event Ordering**: GitHub does not guarantee webhook event order; reordering is handled on a best-effort basis.

Before upgrading to schema 17, back up the database. Migration 16 adds the separate external verification table and its retention index; migration 17 adds a covering workflow-run status index without modifying retained evidence. Verify rollback compatibility on the actual database before starting an older binary. Rolling back to a binary that reapplies the old unscoped shared-command repair requires restoring that backup; a binary-only downgrade against the upgraded volume is not supported.

Schema 18 adds durable webhook admission receipts. See [durable admission and rollout constraints](docs/durable-webhook-admission.md); a binary-only downgrade with intake active is not supported.
