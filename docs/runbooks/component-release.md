# Component release checks and outcomes

Use a clean, committed checkout. `make release-check PREPUSH_BASE_REF=origin/main`
checks the proposed diff locally before pushing. For an already published single
commit use `HEAD^` as the base. The command prints the selected release plan as
JSON. Check the component, generation, expected predecessor and `workerTarget`
before publishing through the push to `main`.

The hosted plan job checks release declarations and source constraints. For a
nonempty production plan the trusted runner reads the live management mode,
predecessor and referenced resources before regression tests and image builds.
Each preflight report describes one component. A passing preflight grants no
write authority. Preparation still verifies the artifact and rendered resources,
including field ownership. The writer rechecks live state under its lease.

## Investigate one attempt

Use an authenticated GitHub CLI (`gh`) with read access to the workflow run,
artifacts and logs. The GitHub Actions run ID is the number after
`/actions/runs/` in the workflow URL. The command works from any directory.
It reads the latest attempt of that run and never writes to the cluster.

```sh
fugue explain "$COMPONENT" --run "$RUN_ID"
fugue explain "$COMPONENT" --run "$RUN_ID" --json
```

The repository defaults to the CLI release repository. Use `--repo OWNER/REPO`
for a different installation. A successful query can describe a failed release.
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
