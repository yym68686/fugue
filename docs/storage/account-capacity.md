# Workspace application storage

One tenant buys a total application capacity. Each service has its own volume
and mount. For a 60 GiB purchase, one service can use the whole 60 GiB or
two services can use 48 and 12 GiB. Releasing blocks in one directory
immediately makes them available to the others. There is no per-service
guarantee inside this contract. Use independent storage or separate
workspaces for mutually untrusted writers or a service that must always
have free space.

A GiB is 1,073,741,824 bytes. The kernel counts allocated blocks, including
directory overhead, some metadata, preallocation and deleted files still
held open. Files and directories have a separate count limit. Applications
must handle short writes and check sync errors. At the limit reads and
some in-place updates may still succeed. Parent filesystem free space and
the application's PVC request do not measure remaining capacity.

## Owner workflow

The billing page shows **Application storage** only in eligible workspaces
or where a contract already exists. Select the desired total GiB and review
the hourly and monthly changes, any other commitments, and the managed
resource total. Delivery of the first quota can start billing for the entire
resource package even if there are no apps. Stopping or deleting the last
app retains the capacity and its fee. This release supports purchases and
increases only. File exhaustion needs a reduction in file count.

With an unrestricted tenant key carrying explicit `storage.read` or a
platform administrator, inspect the workspace selected in the CLI.

```sh
fugue storage capacity --json
```

A billing administrator can quote, confirm the reviewed terms and check
a receipt for the selected tenant. Use a fresh key for a new order. Preserve
the exact quote and key across interruptions. Keep the quote private.

```sh
fugue storage capacity plan --gib 60 --allow-total-increase > quote.json
# Review quote.json before continuing. Check executable, target total and price.
fugue storage capacity apply --quote quote.json --idempotency-key "$ORDER_KEY"
fugue storage capacity order "$ORDER_ID" --json
```

Omitting `--allow-total-increase` prevents raising the paid storage total.
The quote expires after ten minutes. Only the server can determine whether
an interrupted confirmation was already accepted. An identical replay
returns the same receipt even after expiry. A 202 response means pending.
Check for completion and a matching fresh reading from `GET /v1/storage/capacity`.
A stale result omits usage and remaining space.

Once delivered, choose an external container image and a directory mount.
With the default rollout, a qualified new service needs only the path.
In the explicit rollout use `--storage-scope account` with `--mount /data`.
A deployment credential cannot buy more capacity. A project-scoped key
can explicitly request a qualified mount without being able to read the
account. Child workloads have no delegated access. The request shape is

```yaml
persistent_storage:
  capacity_scope: account
  mode: movable_rwo
  mounts:
    - kind: directory
      path: /data
```

Never send a size, reservation, class or existing claim with a new workspace
mount. The old application capacity endpoint returns `409
storage_capacity_account_scoped` for these services. Application status
describes the private mount, without attributing the whole workspace's
usage to a single app. Existing dedicated volumes, legacy requests, V1
pools, V2 grants, replicated storage and databases keep their contracts.
The first rollout excludes workspaces needing conversion of existing
volumes or unbounded managed image storage. External images are pulled
directly. Managed builds and retention require a separate enforceable
budget before admission.

## Placement and rollout checks

Use `fugue admin storage readiness RUNTIME_ID --json` to inspect the
current policy without allocating storage. Layout 3 reports `account_node`.
All of its volumes must stay on one node. Independent application placement
across nodes requires a separately qualified provider. Check that requirement
with `--require-placement cross_node`. The command exits nonzero on all
current layouts. Never substitute a node-local result for this check.
See the [isolated data path tests](../../tests/storage-handoff/README.md)
for local evidence and the remaining release criteria.

## Operator rollout

1. Release schema, controller, API and compatible consumers in that order.
   Leave `nodeStorage.accountEnabled` false and the runtime policy disabled.
   Verify the actual source revisions, ready images, live OpenAPI, app
   specifications, unchanged tenant commitments and the absence of new
   bindings. The standard billing read may accrue usage. For a read-only
   comparison use the admin capacity ledger below.
2. For a separately authorized trial, use the [node pool prerequisites](node-pools.md)
   with a **new empty dedicated** linear VG and its ext4 project-quota LV.
   Use updater v71 or a compatible successor. Mount the new filesystem
   with `rw,prjquota,nodelalloc`. Verify these options on the actual mount
   and again after a reboot. The updater checks the options before
   registration, during inventory and writes, and in the running guard.
   New orders need the measured `ext4_nodelalloc` device capability.
   Existing v70 journals retain their identity and continue reporting.
   An update alone cannot qualify an old device. Keep its existing
   commitments until a separately authorized migration or retirement.
   Set `account_v3` and
   `directory_driver_verified` to true in the root-owned node profile only
   after testing the real device, boot fence, user namespaces and driver.
   No foreign LV or V2 project belongs in this domain. Keep both the node
   journal and device identity across boots. No existing pool is converted.
3. Validate the opt-in chart with `nodeStorage.enabled` and
   `nodeStorage.accountEnabled` on the approved cluster. The
   `fugue-account-ext4-v3` class requires OpenEBS LocalPV hostpath,
   WaitForFirstConsumer, Retain, the managed volume root and no separate
   PVC hard limit or auto-expansion. The 1 MiB request is a provisioning
   parameter. Verify real writes beyond it and verify that unauthorized
   consumers, alternate claims, service account tokens and node changes
   are rejected. Check the worker advertises `storage_account_v3` and
   publishes complete schema 3 inventories.
4. Review the domain as in the node pool guide. Set `sellable_bytes` and
   `sellable_inodes` from verified net budgets, with at least the platform's
   10% margin and any additional measured filesystem and safety overhead.
   `inode_limit` applies once per workspace. Set `max_volumes` for directory
   slots. Transition discovered → verifying → ready using current device
   and inventory evidence. Do not count the filesystem again as free VG
   capacity. The full target remains committed, including during delivery.
5. Review the existing runtime policy using
   `/v1/admin/storage/policies/{runtime_id}`. Use `contract_eligibility`
   and `default_mode` both set to `account` with `allow_full_reservation`
   and `allow_replacement` false. Keep the existing revision, valid window
   parameters and exclusions. For a pilot set `rollout_percent` to zero
   and list exact approved workspace IDs in `included_tenants`. Preview each
   update and submit only its matching review digest. In `observe` inspect
   `workspace storage shadow decision` on eligible new mounts. No quota or
   member is created by shadow evaluation. In `explicit` rehearse two
   services and a 60 to 100 GiB increase. Enter `default` only after
   independent peak-load, isolation, crash and billing verification.
6. The quote probe verifies runtime, node identity and StorageClass. In
   an existing namespace it dry-runs a correctly labelled PVC to evaluate
   the actual admission policy, including claim count and resource limits.
   For a new workspace the preview dry-runs namespace creation. An approved
   confirmation may leave an empty namespace if the subsequent PVC dry run
   fails. Neither rejection creates an order or charges the account. Physical
   availability and the quote are checked again under the database locks.
   Expansion creates no PVC and does not change service revisions.

## Verification and recovery

```sh
fugue api request GET /v1/admin/storage/node-pools --json
fugue api request GET "/v1/admin/storage/policies/$RUNTIME" --json
fugue api request GET "/v1/admin/storage/tenants/$TENANT/capacity" --json
```

The admin ledger groups the account, node, project, sequence, committed
capacity, hold against the current budget, and member identities. Add the
confirmed capacity and held bytes once to legacy, recovery and other node
commitments. The customer's remaining space equals confirmed capacity minus
fresh project usage, floored at zero. The administrator's remaining budget
is a different quantity. Alert on uncovered commitments, missing or stale
sequences, mismatched member identity, late image usage, unverified orders
and premature write failures. Check event metadata for a single
`storage_change_id` at settlement. Never interpret a missing report as zero.

For rollback, freeze new allocations. Preserve running limits, ownership,
journals, observations, order reconciliation and retention. Reconcile a lost
receipt against the same revision and a complete covering inventory before
billing. An operator may reverify a failed device only after correcting the
underlying condition. The retry uses the original task and keeps its maximum
exposure. Isolate an unhealthy domain and keep writers off an unmounted root.
Never replace the writer on another node merely because the original worker
is unreachable. Shrink, unsubscribe, data destruction, cross-account transfer
of members and automatic relocation require additional fencing and evidence.
Do not revert to readers that cannot represent layout 3 after enrollment.
