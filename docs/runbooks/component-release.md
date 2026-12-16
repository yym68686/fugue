# Component release checks and outcomes

Use a clean, committed checkout. `make release-check PREPUSH_BASE_REF=origin/main`
checks the proposed diff locally before pushing. For an already published single
commit use `HEAD^` as the base. The command prints the selected release plan as
JSON. Check the component, generation, expected predecessor and `workerTarget`
before publishing through the push to `main`.

The same command lists independent Worker handoffs, DNS transport, port and
slot operations, and selected maintenance jobs on stderr. It lists production
inputs separately so an unfamiliar declaration remains visible. For a machine
readable copy set `RELEASE_OPERATIONS_FILE` to a path outside the checkout.
The component plan on stdout retains its original digest and format. A valid
handoff declaration verifies static protocol support only. At execution time
the independent jobs still check the current source, live predecessor, owner,
leases, probes and connections.

An empty component list can accompany a Worker handoff. Check the handoff
selection before concluding that no change is planned. For a historical
replay use a checkout of that revision and its parent as the base. The
comparison must include deletions and the exact component intents.

The hosted plan job checks release declarations and source constraints. For a
nonempty production plan the trusted runner reads the live management mode,
predecessor and referenced resources in parallel with tests and unpublished builds.
Each preflight report describes one component. A passing preflight grants no
write authority. Preparation still verifies the artifact and rendered resources,
including field ownership. The writer rechecks live state under its lease.

## Investigate one attempt

Use an authenticated GitHub CLI (`gh`) with read access to the workflow run,
artifacts and logs. The GitHub Actions run ID is the number after
`/actions/runs/` in the workflow URL. The command works from any directory.
It reads the latest attempt of that run and never writes to the cluster.

```sh
fugue explain --run "$RUN_ID"
fugue explain node-worker-handoff --run "$RUN_ID"
fugue explain "$COMPONENT" --run "$RUN_ID"
fugue explain "$COMPONENT" --run "$RUN_ID" --json
```

The repository defaults to the CLI release repository. Use `--repo OWNER/REPO`
for a different installation. A successful query can describe a failed release.

Run history lists each attempt separately. It never fills a missing receipt with
evidence from another attempt. Select one attempt when tracing a particular
write.

When newer inputs on main stop planning, read `fleet.superseded.step` and
`changedInputs`. The receipt confirms zero writes **for that step only**.
`plan` stopped before node observation. For `continue-plan`, the first
dispatch and its verified result still belong to this attempt. Follow
`next=check_current_main` to the new main run before deciding whether to
act. Other component receipts in the same workflow remain independent.

```sh
fugue explain --run "$RUN_ID" --history --json
fugue explain --run "$RUN_ID" --attempt 3 --json
fugue explain edge-fleet --run "$RUN_ID" --history --json
fugue explain edge-fleet --generation "$GENERATION" --node "$NODE_UID"
```

The Fleet query without `--run` searches only the ten most recent main
workflows. Use an exact run ID for older evidence. These reports
describe release-time observations. Actual tenant traffic requires separate evidence. The Worker
`--guardian-namespace` readback can compare either an independent handoff
or a Fleet handoff with its specific current Guardian submission. Select
the exact run, attempt and physical node for a Fleet comparison. This reads
through the current kubeconfig without creating or retrying an operation.

```sh
fugue explain edge-fleet --run "$RUN_ID" --attempt "$ATTEMPT" --node "$NODE_UID" --guardian-namespace "$CONTROL_NAMESPACE" --json
```

Keep the historical `handoff` and later `guardianReadback` separate. If the
submission is absent, investigate the original operation. Windows can show
the Fleet action but needs a macOS or Linux reader to validate Guardian.
For the current monitor, use the repository tool from the checkout with the
normal read-only cluster context. This is a separate observation.

```sh
go run ./cmd/fugue-declarative-release explain "$COMPONENT"
```

Read `attempt.revision`, `outcome`, `commitState`, `reason` and `next` together.
Compare with `currentMonitor` and `guardianStatus` when available. A run shows
the evidence captured at that time. A direct writer's current monitor describes
the monitored release only. `initialAttempt` preserves the original direct
failure when a read-only reconciliation produced a later receipt.

| Evidence | Next action |
| --- | --- |
| `preflight_blocked` or `rejected` with `not_committed` | Correct the named input or wait for a change in live evidence. Leave the serving record alone. |
| `draining` | Keep the old Worker and connections. Guardian resumes after drain evidence changes. |
| `unknown` or only `preflight_passed` | Check the exact job and immutable receipts. Missing evidence cannot establish a switch. |
| `restored` or `compensated` | Verify the predecessor and current health independently. The candidate failed. |
| `committed` | Verify the intended consumer and the business outcome for this revision. |

Do not resubmit an unchanged blocked plan. An interrupted group transition can
adopt a monitor only after read-only reconciliation proves the exact switch and
the writer rechecks the same candidate, plan, artifact and live state under lease.

### Node evidence and later drain receipts

The run overview also shows one row per physical Edge node. Check the node
UID as well as the group. The engine revision identifies the reconciliation
policy in force. It can predate the workflow revision. `changedAt` records the
last change in the node decision. `witnessAt` records the actual public sample.
`observed_in_job` means the paired HTTP/2 and HTTP/3 sample falls within the
job interval. `historical` identifies a reused witness. A planned action has
no verified outcome yet. A later selector check reads the finish artifact.
A read-only review names the original run that changed the selector.
Old reports without an attempt identity can only supply observations.

Compare `workerRevision` (selected) with `idleWorkerRevision` (installed on
inactive ports). The inactive Worker may still serve established connections.
A retained journal identifies the old connection set. Its creation time
is independent of the public sample and the job window. Check
`remainingConnections` and `forcedConnections` for that generation. Even
when the Front reports completion, wait for Guardian to archive the drain
before rotating a retained slot. Missing counters mean unknown.

When a handoff reports a pending drain, an operator with read access to
Guardian records can check the same submission. Only an explicit
`--guardian-namespace` loads the current Kubernetes context. Use the cluster
that owns the release. The query reads the submission, journal and receipts.

```sh
fugue explain node-worker-handoff --run "$RUN_ID" --guardian-namespace "$CONTROL_NAMESPACE"
```

Compare `atRelease` and `guardianReadback`. A readback must match the original
journal, declaration, plan and any recorded terminal result or drain.
`observedGeneration` comes from the actual activation receipt, including
after rollback. A later drain receipt can settle the remaining connections
even after the public Worker has changed again. Use the selected revision's
request evidence to verify subsequent traffic.

## Worker scope and recovery

An A/B transition binds a group. A node-local marker blocks group writes. For a
node candidate, declare the pinned hostname, group and slot in its workload. A
fixed slot also binds the node UID and digest of `idle-slot.json` beside the
intent. The public Service, EndpointSlice, selected Front and active process must
agree before replacement. Preparing a candidate does not authorize a handoff.
Use the declared handoff for that node. Guardian evaluates journal transitions,
while the driver verifies the live selection, TLS and connection drain.

```sh
python3 -B -m scripts.reconcile_node_participation "$POLICY" --observe-handoff \
  --worker-release "$SOURCE_REVISION" "$IMAGE_DIGEST" --evidence "$NEW_REPORT_PATH"
```

Check the five facts separately under `members[].handoff.release`. They cover installation,
Front selection, DNS eligibility, DNS adoption and a real successful request.
`null` means that the required evidence is unavailable. A probe or a quiet
trial cannot establish a successful request. Temporary failures may enter trial
after backoff with matching identity and authorization. Quota holds require an
authorized reset. Only successes in the new window count. Maintenance and
manual holds remain in effect until their declarations change.

## Reading historical evidence

A workflow failure and a component receipt answer different questions. The
overview shows failed jobs and steps alongside the plan and component results.
The Worker view checks the sealed journal, independent plan, held and fresh
socket identities, and the matching Front generation. A reservation is still
pending. After a lost reply, look up that submission before doing anything
else. Selection and a canary cannot establish production traffic. A measured
drain does not grant permission to retire the predecessor. Expiry of an
artifact leaves an evidence gap. The timestamp belongs to the retained
observation and makes no claim about current service.

## Reproduce a blocked transition locally

Run the relevant test from the repository root on macOS or Linux. These
examples use synthetic state, local sockets and the production decision code.
Use `-v` to inspect each named case and confirm it ran.

* If the replacement is unavailable, verify Pod identity and storage overlap
  before retiring any replica. A failed rollout recovers the durable prior spec.

```sh
go test -count=1 ./internal/controller ./internal/model -run '^Test(DeploymentRolloutReportsUnavailableReplacementBeforeOldReplicaDrain|RestoreFailedManagedAppRolloutUsesDurablePreviousSpec|OnlineRolloutPreservesStorageAndPlacementBoundaries|RolloutWaitsRequireContinuousPodIdentityAndCause)$'
```

* A retained TCP stream can outlive its deadline. Check the quiet window and
  the actual HTTP/3 admission decision independently.

```sh
go test -count=1 ./internal/edgegroupfront ./internal/edge -run '^Test(NaturalDrainKeepsBothTCPStreamsBeyondDeadline|NaturalDrainRequiresActualExitAndQuietWindow|ExternalHTTP3DiscoveryReportsActualDecisionAndEvidenceLifetime)$'
```

* A staged deployment can hold a reader only with independent DNS quorum.
  Reopen the checkpoint and verify refresh before the old proof expires.

```sh
go test -count=1 ./internal/platformconfig ./internal/edgecontrol ./internal/dnsserver -run '^Test(DNSRouteDispatchRequiresSafeOverlap|GroupDispatchFencesFullToGrayReader|DNSArtifactApplyProbeCheckpointRestartAndFailedCandidate|DNSProbeDeferralLeavesTimeForFullCheckpointRefresh)$'
```

* After a lost reply, read the original operation and the later drain receipt.
  A missing or mismatched receipt leaves the handoff unconfirmed.

```sh
go test -count=1 ./internal/releasequery ./internal/releaseguardian -run '^Test(SameWorkerReadbackCanCompleteDrainButCannotRewriteCutover|RetainedWorkerCountersAreBoundToTheSelection|IndependentNodeWorkerEvidenceCannotBeReplayedOrDowngraded)$'
```

For the interrupted submitter and real TLS connections, run the independent
Front rehearsal on an idle host. It needs local loopback sockets.

```sh
FUGUE_TEST_NODE_WORKER_REAL_FRONT=1 go test -count=1 ./cmd/fugue-release-guardian -run '^TestIndependentNodeWorkerWitnessSurvivesRunnerTermination$'
```

## Verification cost

After `release_plan`, hosted repository checks, PostgreSQL selection, static
Edge checks and any unpublished component builds run alongside the main
preflight. An empty plan still checks the exact SHA and release count on a
hosted runner. A nonempty plan uses the production runner to read management
mode and the live predecessor. Independent maintenance declarations keep
their own selectors and checks.

`prepush` requires all three check jobs and, on main, a successful preflight.
It rechecks the immutable plan and runs the selected ownership and recovery
rehearsals. Keep selection inside the check jobs so a skipped ancestor cannot
suppress a required deployment. A selected SQL rehearsal gets a fresh
loopback-only PostgreSQL instance and tears it down on exit.

`component-candidate` exports one OCI layout per image repository with read-only
workflow permissions. It binds the revision and plan digest in the image.
`component-build` waits for both the candidates and `prepush`, checks the
same-run layout, config and layer digests, and serializes publication per
repository and revision. A pre-existing tag must verify against the same
digest. Each component needs a separate registry verification receipt.
Never retag a different candidate to resolve a mismatch. Inspect the plan,
candidate metadata and published index first. Deployment still checks the
live predecessor and the actual result.

Static Edge archives require both `prepush` and `static_edge_checks`. Managed
SSH acceptance compiles its node test programs while the disposable cluster
starts. Network isolation must pass before the independent gateway, direct
runtime and native client scenarios run together. All three results remain
mandatory, including the full outage and connection continuity checks.

A clean commit containing only eligible release and production JSON files
compiles the release validators and skips the static Edge checks and archive.
The fixture compiler rechecks this decision and stops on any disagreement
with the planner. The release plan, preflight, declared fixtures and safety
checks still run. Mixed inputs, symlinks, deletes, dirty checkouts and tags
use full compilation.

Local `make test` checks OpenAPI drift first, runs Go and script tests
concurrently, then runs the static Edge checks. Make and prepush use Go’s
default build cache unless you set `GOCACHE`. The full prepush build links
every command with `-ldflags=-w` to omit DWARF in the discarded binaries.
Release packaging uses its own build flags.

Add a normal script test as `scripts/test_<module>.py`. The same owner
in `scripts/script_tests.py` discovers the full suite for `make test-scripts`
and collects sibling and transitive consumers for prepush. Add explicit
ownership there for data or dynamic imports. Unowned Python changes select
the whole suite. CI includes the Fleet and database selection tests even
on unrelated changes. Named safety and integration checks retain their
separate receipts. Run `make release-check PREPUSH_BASE_REF=origin/main`
against a clean committed change before publishing. Verify the selected
component list and independent operations against the intended outcome.

The PostgreSQL selector accepts regular Markdown documentation, recognized
Fleet scripts and independent deployment data alongside owned Go changes.
`prepush_shadow.go_impact` resolves all owners, actual imports and implicit
test inputs in one graph. The repository job runs named source ownership
checks independently. PostgreSQL compares the affected packages with
`go list -test` and runs each selected SQL package in full. With no linked
consumer, it keeps the operation queue integration tests. Setup, migration,
access and restart checks still run in either case. Shared state, schema,
transaction or harness changes, deletions, unknown inputs and missing or
contradictory dependency evidence take the full path.

Read the selection step before investigating a registry or SQL failure.
Independent inputs skip the database entirely. A tag can reuse only a
successful full step from the latest successful attempt of the same main
push with matching base, revision, Go version, runner image, platform and
pinned database image. Selection needs no registry access. An unavailable
receipt runs the tests. Local `make test-postgres` always uses the full batch.

For timing comparisons, separate single-component changes from releases
spanning multiple components. Keep no-release changes separate. Measure
workflow time from creation to completion and queue time from job creation
to start. Report sample counts with P90, exclude reruns and report failures
separately. For rollout latency, use the first verified live observation for
the exact revision. A job completion timestamp gives only an upper bound.

The planner, fixture compiler and database job cache builds using the module
files and the corresponding build script. Record cache hits separately
from test results. Each disposable PostgreSQL service uses a bounded 3 GiB
memory filesystem. Each fixture retains its own database or schema.
API and controller fixtures keep one idle connection per pool. Platform
state tests use a private clone of the migrated template. The standalone
`FUGUE_TEST_DATABASE_URL` harness still migrates a private schema.
Cold migration and Kubernetes recovery
rehearsals keep their separate storage. A local targeted run can exercise
recovery with the regular test template. For example, after provisioning
an empty loopback database and setting `FUGUE_STORE_TEST_POSTGRES`, run

```sh
bash scripts/test_postgres_store.sh -run '^Test(TrafficLKG.*Recovery|AvailabilityRecoveryPostgres|ProducedTrafficLifecyclePostgres|StorageGrowthSQLWitnessWithLocalPostgres)$'
```

This still performs setup and access checks. Only the final test batch
uses the filter. Create another empty database for the full suite.

Measure the interval from push to business verification separately from
workflow duration. Track the first missing fact, time to diagnose it, and
any follow-up release needed because a later transition was missed. Compare
declaration-only, local code and full regression runs separately.
