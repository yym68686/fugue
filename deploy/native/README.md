# Native control-plane publisher

The management node polls public Git over HTTPS every minute, one first-parent
commit at a time. Push one direct-child atom on main with the corresponding
component intents. API, controller, schema and release-guardian belong to this
publisher. Split updates to other lanes, infrastructure, or database handoffs.
Those have separate authorization and evidence. A release changes no tenant app.

## Build and trust

The versioned management program, declarative writer and runtime recipes are
installed independently from a reviewed Git revision. The systemd service uses
the management node's existing Kubernetes admin context. Treat main as trusted
production code. Pin a new management program and review its CLI compatibility
when changing the writer, operational scripts, runtime recipes or trust roots.
The builder has no API token, credentials, intake access, host paths, Docker
socket or privileged capabilities. It uses an RWO local cache and compiles
linux/amd64 binaries. The Git commit, Job UID, checksums, plan, registry
read-back reports, receipts, prewrite bundles and outcomes are kept on the
management node. Back up that directory with the cluster recovery material.

The runtime layout is tied to a Dockerfile digest. Reuse only pinned OS and
third-party tool layers. Replace every first-party binary and COPY input.
Publish via a loopback port-forward to the private registry intake, then
verify through the TLS reader. The first move from an external registry
requires expectedPreviousRepository from the exact predecessor commit.
Omit that field on subsequent same-repository releases. Never repoint an old tag.
Monitor free space, origin CA and serving certificate expiration.

## Operation

Install deploy/native under /opt/fugue-native-release from the approved commit
and the cluster-built, checksummed fugue-declarative-release under
/var/lib/fugue-release-manager/bin. The state directory contains a full Git
checkout named repo and a cursor initialized once to the audited starting parent.
Provide the release-cache PVC in fugue-release-build, the pinned registry runtime
layers, private origin intake, trusted CA and k3s management context. Install
both units and enable the timer. The lock excludes simultaneous runs.

Use systemctl status fugue-native-release.timer and journalctl -u fugue-native-release.
From a checkout containing both revisions, run
`python3 -B deploy/native/manager.py --scope /path/to/plan.json` for a
read-only ownership check. Use the version corresponding to the installed
publisher. The command reads Git and the compiled plan. It performs no
fetch, build, registry access or deployment. Split a plan with
`splitRequired` before pushing. Host packages have their own
`hostPublication` entry even if no component release is selected.

The cursor follows Git, including changes with no native work. For each
revision check `records/<commit>/plan.json`, `build.log`, `checksums` and
the component's `receipt.json`, `result.json` and `verified` marker. A
`skipped` state means the native publisher made no release. It can advance
the cursor and has no bearing on other publishers. Older versions recorded
`verified` for these commits too. A restart between writing terminal state
and advancing the cursor checks scope and exact native markers again.
Never use the cursor as evidence of a running component, a host package,
or a traffic change. Independently check the selected consumer and traffic.

For rehearsal, run manager.py --preview <commit> at the next direct child. It
builds and publishes candidates and prepares plans without applying workloads.
Never use the preview branch as the production authority.

A failed attempt blocks its cursor. Stop the timer and inspect the exact
record before recovery. For an interrupted direct writer run the installed
fugue-declarative-release reconcile EXECUTION RESULT from the recorded checkout.
Use Guardian status and immutable desired target for API. The declarative
writer performs its existing guarded rollback on rollout failure. Never
reverse schema changes automatically. Archive a failed prewrite directory
before rebuilding only after proving that no component changed. After a
partial success retain the verified receipts and reobserve those targets
before resuming. Never blindly retry a write or skip an unverified commit.
The timer can be stopped independently of the API and Controller.

## Source environment

For a Fugue manifest service, existing keys including explicitly blank values
survive rebuilds. Defaults fill absent keys. To replace a specific existing
key, declare a resolved nonblank value in env and name it in force_env.
Generated credentials cannot be forced. Treat existing values as manual when
their original provenance is unknown. Preview and operation summaries only
show counts.

```yaml
services:
  web:
    build: {context: ., dockerfile: Dockerfile}
    env:
      LOGIN_CLIENT_ID: ""
      LOG_LEVEL: "info"
    force_env: [LOG_LEVEL]
```
