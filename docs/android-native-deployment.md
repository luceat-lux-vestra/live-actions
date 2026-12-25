# Native Android deployment runbook (Termux)

This is an operator runbook for the ARM64 Android/Termux deployment of this fork, not a change to upstream Linux release targets or an assertion of support for every Android device. Keep the dashboard, read APIs, SSE and metrics private or behind an authenticated reverse proxy as described in [SECURITY.md](../SECURITY.md).

## Build and stage

- Select the reviewed integration commit and verify its full SHA and Git tree against the accepted source. Start from a clean checkout. Build the frontend with the locked dependencies, or reuse the previously verified output only when the frontend source and build inputs are unchanged. Record artifact provenance. Before the Go build, verify the staged frontend against a trusted complete file manifest (relative paths and SHA-256 hashes) recorded from the successful locked frontend build, not generated from the staging copy. Require an exact file set and matching hashes, including nonempty `frontend/dist/index.html` and its JavaScript/CSS entry assets, dynamic chunks and other output assets. For reuse, verify the frontend source and build inputs against the manifest's recorded provenance. A successful embed/build alone does not establish that the frontend can start. If the manifest or its provenance is unavailable, rebuild the frontend from locked inputs and record a new manifest.
- Use a compatible Android NDK ARM64 compiler (for example `aarch64-linux-android28-clang` on the build host for an Android device with API level >= 28), or native Termux Go and Clang. The compiler, Go version, dependencies and Android API level must be compatible with the target. Do not silently fall back to Linux when the Android build fails.
- Build with `GOOS=android GOARCH=arm64 CGO_ENABLED=1` and the `netcgo` build tag. Set `CC` to the verified compiler path. Use the repository's Go module requirements; do not change module versions to make a deployment succeed without separate review. The following example is only for a verified Git checkout at the repository root. Set `CC`, `SOURCE_SHA` and `SOURCE_TREE` to the approved compiler and exact reviewed commit/tree IDs, and `FRONTEND_MANIFEST` to an absolute path outside the checkout containing the trusted JSON object mapping repository-relative file paths to lowercase SHA-256 hex digests (for example, `{"frontend/dist/index.html":"<64 hex digits>", ...}`). Record that object from the accepted frontend build, never the staging copy. The example requires Bash and Python 3 on the build host. Use trusted toolchain executables and environment; the verifier uses Python isolated mode without site initialization so imports do not load modules from the checkout or user site. Each prerequisite explicitly exits on failure, including when the enclosing shell tests the block's exit status. It compares the complete staged regular-file map with the trusted manifest and rejects symlinks or special files. Use a fresh checkout with only the approved frontend output as untracked/ignored files; keep caches, staging and the manifest outside the checkout. For an archive build, independently verify the archive digest and its association with the approved commit/tree before extracting into a clean workspace; do not use this Git-checkout example or stamp an unverified SHA.

```bash
(
  set -euo pipefail
  head=$(git rev-parse HEAD) || exit 1
  tree=$(git rev-parse HEAD^{tree}) || exit 1
  test "$head" = "$SOURCE_SHA" || exit 1
  test "$tree" = "$SOURCE_TREE" || exit 1
  checkout_status=$(git status --porcelain --untracked-files=all) || exit 1
  test -z "$checkout_status" || exit 1
  test -s frontend/dist/index.html || exit 1
  test -d frontend/dist/assets || exit 1
  # Explicit exits also protect callers using if or || around this block.
  python3 -I -S - "$FRONTEND_MANIFEST" <<'PY' || exit 1
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

root = Path('frontend/dist')
if root.is_symlink() or root.parent.is_symlink():
    sys.exit('symlink in frontend output path')
# Without exclude rules, ls-files also lists ignored untracked files.
others = subprocess.check_output(['git', 'ls-files', '--others', '-z'])
if any(p and not p.startswith(b'frontend/dist/') for p in others.split(b'\0')):
    sys.exit('unexpected untracked/ignored file outside frontend output')

expected = json.loads(Path(sys.argv[1]).read_text())
actual = {}
def fail(error):
    raise error
for directory, dirs, files in os.walk(root, onerror=fail):
    for name in dirs + files:
        p = Path(directory) / name
        if p.is_symlink():
            sys.exit(f'symlink in frontend output: {p}')
    for name in files:
        p = Path(directory) / name
        if not p.is_file():
            sys.exit(f'non-regular frontend output: {p}')
        actual[p.as_posix()] = hashlib.sha256(p.read_bytes()).hexdigest()
if not actual or actual != expected:
    sys.exit('frontend manifest file set or digest mismatch')
PY
  build_date=$(date -u +%Y-%m-%dT%H:%M:%SZ) || exit 1
  test -n "$build_date" || exit 1
  GOOS=android GOARCH=arm64 CGO_ENABLED=1 CC="$CC" \
    go build -mod=readonly -tags netcgo -trimpath \
    -ldflags "-X main.commit=$SOURCE_SHA -X main.date=$build_date" \
    -o /path/to/staging/live-actions.next .
)
```

- Inspect `go version -m` (target OS/architecture, CGO, compiler/build flags where present, and VCS metadata where available); record the source commit/tree, actual toolchain and SHA-256 of the staged binary. A source archive build without VCS stamping requires independent archive provenance verification.
- Transfer into an executable Termux-private staging directory, not shared Android storage. Recheck the SHA-256 on the device before any service interruption.

A static `linux/arm64 CGO_ENABLED=0` executable can start and serve HTTP on Android while failing Go DNS resolution (for example, a refused lookup on `[::1]:53`). A successful curl request alone does not test the Go resolver. Runtime `GODEBUG=netdns=cgo` cannot add missing CGO support. Do not pin GitHub IP addresses, alter system DNS, require root, or weaken TLS validation as a workaround.

## Device preflight (required before cutover)

Using the same target/toolchain/build tags and relevant runtime network environment as the application, run a Go probe on the actual device. For enabled reconciliation (including the S10 deployment), require DNS resolution of the configured GitHub API hostname, TLS-verified HTTPS, and an authenticated read of a known workflow job using the existing read-only reconciliation token; verify its identity and status against GitHub. For outbound WebSocket transport, also verify the required API and relay connectivity and credentials for that transport without creating production subscriptions in the probe. For inbound HTTP-only deployments with reconciliation disabled, outbound API reachability is diagnostic, not a cutover blocker. For all modes, use the same SQLite driver/version as the application to exercise create/insert/read and WAL on a scratch database; do not write to production DB in the probe. Pass credentials through a protected input channel, never command-line arguments, logs or evidence. Failure of any probe required by the enabled features blocks cutover; do not mistake it for an application lifecycle defect.

Check the runit service, actual supervised application PID and /proc/PID/exe SHA-256, on-disk executable hash, effective port/database/reconciliation configuration (without printing secrets), health/readiness, free space and schema. Use the deployed migration table, not SQLite user_version, as the schema authority. Confirm current and target migration compatibility before approving rollback. Establish that the backend's direct access is restricted independently of the authenticated proxy, as required by SECURITY.md; a successful local request alone does not establish that isolation. If the intended isolation cannot be established, leave cutover blocked. For the accepted 2026-12-15 deployment the schema was 15 and no migrations changed.

For the same-host S10 reverse proxy, explicitly configure `BIND_ADDRESS=127.0.0.1` and the existing port `18080` through the protected service environment. Check that the proxy uses the same loopback endpoint and verify the replacement's actual bound address (the explicit listener's `listen_address` startup field, with the approved supervised process and artifact). The new explicit listener is reserved before opening/migrating the database; malformed, unavailable or occupied explicit endpoints fail without falling back to wildcard. An unset binding keeps the legacy wildcard behavior, so do not treat the presence of a reverse proxy as isolation. A loopback binding still requires the authenticated proxy, exact webhook route, maintenance containment and delivery-history verification. If the previous executable does not support the explicit binding, it is not an acceptable fallback unless its independent direct-access restriction is established.

## Cutover and rollback

1. Acquire a deployment lock. Confirm the approved previous running/on-disk hash and staged hash again. Capture target lifecycle IDs and the baseline SSE response. If a precondition fails, leave the service running.
2. Copy and verify the previous executable in a protected evidence directory. Stage the replacement on the same filesystem with executable permissions. Record the UTC start of the intake interruption. Where possible, quiesce intake at the ingress/relay without falsely acknowledging new events (use durable buffering or a retryable failure), then let in-flight requests and accepted work drain while the old service is still running. Verify processing or durable persistence of accepted deliveries, including any in-flight batch, and check processing/spill errors. Queue depth zero alone is not proof of durability. An HTTP 202 queued response acknowledges an in-memory event, not a DB commit. If full quiescence or drain cannot be established, extend the verification window back to the earliest accepted delivery that may still be in memory; if that boundary is unknown, record the unresolved coverage as a gap rather than asserting no loss. Gracefully stop the actual service with runit; confirm the service is down before replacing the binary.
3. Take a fresh SQLite backup with the SQLite backup API while the service is stopped (do not copy only the main file of a WAL database). Verify backup quick_check, migration version and target rows. Retain prior evidence; do not overwrite the previous backup.
4. Atomically rename the staged executable into place, restart the service, and verify the supervised PID's running executable hash, effective config, /healthz, /readyz, database integrity/schema and SSE. Compare with the approved artifact, not just a filename or PID. Also load the actual dashboard with the intended base path in a browser or equivalent client, and verify the entry scripts/styles load successfully and the UI initializes. Health/readiness/SSE alone do not test the frontend.
5. On technical failure, stop the replacement and inspect the actual post-failure schema and migration state read-only; startup can commit migrations before serving HTTP. Restore the verified previous executable atomically and start it only if compatibility with the actual DB state has been established. If compatibility is absent or uncertain, keep writers stopped and follow the preapproved recovery plan before starting any binary. Verify the previous running hash, health/readiness, SSE and dashboard initialization (including its actual entry assets) after a compatible rollback. If rollback fails, retain the deployment lock and evidence for manual recovery. Do not automatically restore an older database: valid events and reconciliation writes may have arrived since backup. An incompatible schema requires an explicit recovery plan before cutover. Record the result.
6. After validating the replacement or restored service, explicitly undo temporary intake restrictions, resume forwarding/subscriptions as applicable, and release any durable buffer through its normal replay path. Verify the real webhook intake path is accepting and processing deliveries (local health/readiness alone is insufficient). If intake cannot resume, record the outage as unresolved and follow the approved recovery plan. Record when intake actually resumed and verify deliveries across the entire interruption window and any earlier accepted-but-unconfirmed interval identified in step 2 using available ingress/relay logs, GitHub delivery history, processing logs and durable state. Check shutdown processing/spill failures. Confirm buffered, retried or authorized redelivered events were actually processed or durably persisted for retry, then verify final processing. Include previously successful HTTP 202 deliveries that lack processing evidence; the failed-delivery helper below does not select them. Use authorized delivery-specific replay where available, or record the unresolved gap. Do not treat a 2xx response alone as proof of durable processing. Reconciliation only scans existing rows; it cannot reconstruct an entirely missing run/job. For organization HTTP hooks, [the existing redelivery script](../scripts/redeliver_failed_org_webhooks.sh) can request redelivery of failed GUIDs without a successful attempt in its last-hour window; it requires authorized organization-hook administration, `gh` and `jq`, and performs remote POSTs. Use only when authorized and applicable; for longer windows or other transports use the corresponding delivery history/replay procedure. A successful redelivery request is not proof of processing: verify the resulting delivery and local state. Record any unverified coverage as a gap, not a pass.

Release the deployment lock only after the verified replacement or compatible rollback is healthy, temporary intake restrictions have been undone, intake has resumed, and the acceptance or explicitly unresolved evidence has been recorded. On an abort before service interruption, confirm that the original service and intake remain intact (undo any temporary intake restrictions) before releasing the lock. Retain the lock while recovery, intake, or a rollback remains unresolved.

For the S10 runit deployment, the service is `$PREFIX/var/service/live-actions`, the executable is `$HOME/server/apps/live-actions/live-actions`, and the DB is `$HOME/server/data/live-actions/live-actions.db`. Confirm these paths from the actual running service rather than treating them as portable defaults.

### SSE probe

For a direct local loopback probe on port 18080, request `/events` with `Origin: http://127.0.0.1:18080` (or the matching Referer). The Origin/Referer host:port must match the actual request Host after default-port normalization: for this example use `http://127.0.0.1:18080/events`, not `http://localhost:18080/events`. Use the direct loopback probe for the service cutover gate. For a separate public HTTPS probe, note that current middleware normalizes a portless HTTPS Origin/Referer to :443 and a portless forwarded request Host to :80, so `Origin: https://dashboard.example` with `Host: dashboard.example` returns 403. If the public HTTPS probe is required, the trusted reverse proxy must forward a validated matching explicit host:port (e.g. `dashboard.example:443`), and the external route must be tested end-to-end. Do not spoof an arbitrary client Host or relax the origin check. A loopback pass does not prove public proxy configuration. For another host or port use that request's actual origin and matching Host. Require HTTP 200, text/event-stream, and the connected frame for every approved release. For binaries whose verified subscription contract includes an initial metrics_update snapshot (including the current candidate), require that frame as well. An otherwise healthy older release without that contract need not produce an initial metrics_update on an idle connection; do not induce new webhook traffic to satisfy the probe. A finite curl stream timeout (exit 28) is acceptable only if the required response and frames were received. A headerless probe returns 403 by design; do not relax origin validation. Protect externally reachable read routes independently of origin checks. Verify the same probe on the previous service before stopping it and on the replacement after start.

## Functional acceptance

Technical deployment and functional acceptance are separate. With reconciliation enabled, the worker starts immediately and then follows its configured interval (default 15 minutes); each sweep is bounded to 20 runs and 20 jobs, with shared rate-limit backoff. Stale jobs bypass the minimum-age gate. Do not restart or shorten the interval just to accelerate a backlog.

Capture the exact pre-cutover target IDs from the backup. Compare read-only current rows with authenticated authoritative GitHub responses: IDs, status, conclusion, attempt and applicable UTC timestamps. Run reconciliation uses updated_at and run_started_at; job reconciliation uses started_at and completed_at. Respect run reruns and missing attempt metadata; never manufacture an attempt or completion. Missing/deleted or inaccessible upstream records and genuinely active runs are distinct from failed recovery. Treat local retention deletions as missing evidence, not successful recovery. Check logs for reconciliation errors and preserve bounded observations. Never force terminal rows with SQL or restore a stale DB to make acceptance pass.

## Accepted incident evidence (2026-12-15)

- [PR #14 production acceptance](https://github.com/luceat-lux-vestra/live-actions/pull/14#issuecomment-7723762882): same-source Android arm64 CGO build, device Go DNS/HTTPS/authenticated API and SQLite WAL probes, verified deployment/rollback gates, 27/27 job recovery and exact GitHub parity. No manual lifecycle writes.
- [Run acceptance](https://github.com/luceat-lux-vestra/live-actions/pull/4#issuecomment-7723923986): all 28 original nonterminal runs matched GitHub (1 success, 27 failures), including applicable timestamps and attempts. Combined with the 27 jobs, 55 lifecycle records matched; these are not 55 distinct workflows.
- The previous Linux static executable failed GitHub DNS on Android; the initial SSE deployment probe failed because it omitted the same-origin headers. Both failures were identified independently of application source changes. Zero DNS errors during the bounded post-cutover observation does not guarantee indefinite network health.
