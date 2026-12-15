# Native Android deployment runbook (Termux)

This is an operator runbook for the ARM64 Android/Termux deployment of this fork, not a change to upstream Linux release targets or an assertion of support for every Android device. Keep the dashboard, read APIs, SSE and metrics private or behind an authenticated reverse proxy as described in [SECURITY.md](../SECURITY.md).

## Build and stage

- Select the reviewed integration commit and verify its full SHA and Git tree against the accepted source. Start from a clean checkout. Build the frontend with the locked dependencies, or reuse the previously verified output only when the frontend source and build inputs are unchanged. Record artifact provenance. Before the Go build, require a nonempty `frontend/dist/index.html` and populated `frontend/dist/assets/` from that locked build or verified reused output. A successful embed/build alone does not establish that the frontend can start.
- Use a compatible Android NDK ARM64 compiler (for example `aarch64-linux-android28-clang` on the build host for an Android device with API level >= 28), or native Termux Go and Clang. The compiler, Go version, dependencies and Android API level must be compatible with the target. Do not silently fall back to Linux when the Android build fails.
- Build with `GOOS=android GOARCH=arm64 CGO_ENABLED=1` and the `netcgo` build tag. Set `CC` to the verified compiler path. Use the repository's Go module requirements; do not change module versions to make a deployment succeed without separate review. An example from the repository root of the verified Git checkout, after setting CC and `SOURCE_SHA` to the accepted full commit SHA (for an archive, verify its provenance separately and use that same accepted SHA rather than running Git inside the archive):

```sh
# In a Git checkout, confirm HEAD matches SOURCE_SHA; for a verified archive,
# use the independently verified SHA and archive digest.
test -n "$SOURCE_SHA" && test -s frontend/dist/index.html && \
  test -d frontend/dist/assets && \
  test -n "$(find frontend/dist/assets -type f -size +0c -print -quit)" && \
GOOS=android GOARCH=arm64 CGO_ENABLED=1 CC="$CC" \
  go build -mod=readonly -tags netcgo -trimpath \
  -ldflags "-X main.commit=$SOURCE_SHA -X main.date=$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  -o /path/to/staging/live-actions.next .
```

- Inspect `go version -m` (target OS/architecture, CGO, compiler/build flags where present, and VCS metadata where available); record the source commit/tree, actual toolchain and SHA-256 of the staged binary. A source archive build without VCS stamping requires independent archive provenance verification.
- Transfer into an executable Termux-private staging directory, not shared Android storage. Recheck the SHA-256 on the device before any service interruption.

A static `linux/arm64 CGO_ENABLED=0` executable can start and serve HTTP on Android while failing Go DNS resolution (for example, a refused lookup on `[::1]:53`). A successful curl request alone does not test the Go resolver. Runtime `GODEBUG=netdns=cgo` cannot add missing CGO support. Do not pin GitHub IP addresses, alter system DNS, require root, or weaken TLS validation as a workaround.

## Device preflight (required before cutover)

Using the same target/toolchain/build tags and relevant runtime network environment as the application, run a Go probe on the actual device. For enabled reconciliation (including the S10 deployment), require DNS resolution of the configured GitHub API hostname, TLS-verified HTTPS, and an authenticated read of a known workflow job using the existing read-only reconciliation token; verify its identity and status against GitHub. For outbound WebSocket transport, also verify the required API and relay connectivity and credentials for that transport without creating production subscriptions in the probe. For inbound HTTP-only deployments with reconciliation disabled, outbound API reachability is diagnostic, not a cutover blocker. For all modes, use the same SQLite driver/version as the application to exercise create/insert/read and WAL on a scratch database; do not write to production DB in the probe. Pass credentials through a protected input channel, never command-line arguments, logs or evidence. Failure of any probe required by the enabled features blocks cutover; do not mistake it for an application lifecycle defect.

Check the runit service, actual supervised application PID and /proc/PID/exe SHA-256, on-disk executable hash, effective port/database/reconciliation configuration (without printing secrets), health/readiness, free space and schema. Use the deployed migration table, not SQLite user_version, as the schema authority. Confirm current and target migration compatibility before approving rollback. For the accepted 2026-12-15 deployment the schema was 15 and no migrations changed.

## Cutover and rollback

1. Acquire a deployment lock. Confirm the approved previous running/on-disk hash and staged hash again. Capture target lifecycle IDs and the baseline SSE response. If a precondition fails, leave the service running.
2. Copy and verify the previous executable in a protected evidence directory. Stage the replacement on the same filesystem with executable permissions. Record the UTC start of the intake interruption (including any ingress buffering or relay limitations). Gracefully stop the actual service with runit; confirm the service is down before replacing the binary.
3. Take a fresh SQLite backup with the SQLite backup API while the service is stopped (do not copy only the main file of a WAL database). Verify backup quick_check, migration version and target rows. Retain prior evidence; do not overwrite the previous backup.
4. Atomically rename the staged executable into place, restart the service, and verify the supervised PID's running executable hash, effective config, /healthz, /readyz, database integrity/schema and SSE. Compare with the approved artifact, not just a filename or PID.
5. On technical failure, stop the replacement and inspect the actual post-failure schema and migration state read-only; startup can commit migrations before serving HTTP. Restore the verified previous executable atomically and start it only if compatibility with the actual DB state has been established. If compatibility is absent or uncertain, keep writers stopped and follow the preapproved recovery plan before starting any binary. Verify the previous running hash, health/readiness and SSE after a compatible rollback. If rollback fails, retain the deployment lock and evidence for manual recovery. Do not automatically restore an older database: valid events and reconciliation writes may have arrived since backup. An incompatible schema requires an explicit recovery plan before cutover. Record the result.
6. After successful cutover or rollback, record when intake actually resumed and verify deliveries across the entire interruption window using available ingress/relay logs and GitHub delivery history. Confirm buffered, retried or authorized redelivered events were accepted and processed. Reconciliation only scans existing rows; it cannot reconstruct an entirely missing run/job. For organization HTTP hooks, [the existing redelivery script](../scripts/redeliver_failed_org_webhooks.sh) can request redelivery of failed GUIDs without a successful attempt in its last-hour window; it requires authorized organization-hook administration, `gh` and `jq`, and performs remote POSTs. Use only when authorized and applicable; for longer windows or other transports use the corresponding delivery history/replay procedure. A successful redelivery request is not proof of processing: verify the resulting delivery and local state. Record any unverified coverage as a gap, not a pass.

For the S10 runit deployment, the service is `$PREFIX/var/service/live-actions`, the executable is `$HOME/server/apps/live-actions/live-actions`, and the DB is `$HOME/server/data/live-actions/live-actions.db`. Confirm these paths from the actual running service rather than treating them as portable defaults.

### SSE probe

For a loopback listener on port 18080, request `/events` with `Origin: http://127.0.0.1:18080` (or the matching Referer). The Origin/Referer host:port must match the actual request Host after default-port normalization: for this example use `http://127.0.0.1:18080/events`, not `http://localhost:18080/events`. For another host or port use that request's actual origin. Require HTTP 200, text/event-stream, the connected frame and an initial metrics_update frame. A finite curl stream timeout (exit 28) is acceptable only if the required response and frames were received. A headerless probe returns 403 by design; do not relax origin validation. Protect externally reachable read routes independently of origin checks. Verify the same probe on the previous service before stopping it and on the replacement after start.

## Functional acceptance

Technical deployment and functional acceptance are separate. With reconciliation enabled, the worker starts immediately and then follows its configured interval (default 15 minutes); each sweep is bounded to 20 runs and 20 jobs, with shared rate-limit backoff. Stale jobs bypass the minimum-age gate. Do not restart or shorten the interval just to accelerate a backlog.

Capture the exact pre-cutover target IDs from the backup. Compare read-only current rows with authenticated authoritative GitHub responses: IDs, status, conclusion, attempt and applicable UTC timestamps. Run reconciliation uses updated_at and run_started_at; job reconciliation uses started_at and completed_at. Respect run reruns and missing attempt metadata; never manufacture an attempt or completion. Missing/deleted or inaccessible upstream records and genuinely active runs are distinct from failed recovery. Treat local retention deletions as missing evidence, not successful recovery. Check logs for reconciliation errors and preserve bounded observations. Never force terminal rows with SQL or restore a stale DB to make acceptance pass.

## Accepted incident evidence (2026-12-15)

- [PR #14 production acceptance](https://github.com/luceat-lux-vestra/live-actions/pull/14#issuecomment-7723762882): same-source Android arm64 CGO build, device Go DNS/HTTPS/authenticated API and SQLite WAL probes, verified deployment/rollback gates, 27/27 job recovery and exact GitHub parity. No manual lifecycle writes.
- [Run acceptance](https://github.com/luceat-lux-vestra/live-actions/pull/4#issuecomment-7723923986): all 28 original nonterminal runs matched GitHub (1 success, 27 failures), including applicable timestamps and attempts. Combined with the 27 jobs, 55 lifecycle records matched; these are not 55 distinct workflows.
- The previous Linux static executable failed GitHub DNS on Android; the initial SSE deployment probe failed because it omitted the same-origin headers. Both failures were identified independently of application source changes. Zero DNS errors during the bounded post-cutover observation does not guarantee indefinite network health.
