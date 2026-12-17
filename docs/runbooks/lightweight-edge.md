# Dedicated Edge placement and DNS

A new Edge defaults to lightweight placement. Existing mixed nodes keep their current permissions until migrated. An explicit application or builder grant on initial enrollment selects mixed placement. Shared nodes must leave the pool before migration. This does not change traffic membership, endpoint identity, DNS publication, service replicas or billing.

| Desired placement | Ingress | DNS | Application, build and workload storage placement |
|---|---|---|---|
| Edge on, lightweight on, DNS on | enabled | enabled | blocked |
| Edge on, lightweight on, DNS off | enabled | disabled | blocked |
| Edge on, lightweight off | enabled | unchanged | restores previous permissions |
| Edge off | disabled | unchanged | restores previous permissions |

Use the production node policy declaration for rollout. The independent admin client operations below illustrate the API contract. Inspect workloads and storage before placement changes. Do not change a node that is mid-handoff or has attached tenant storage. Withdraw a serving role through its traffic or delegation policy and verify consumers and connection drain before removing it.

```sh
fugue admin cluster node-policy get "$node"
fugue admin cluster node-policy set "$node" --lightweight-edge on --dns on
fugue admin cluster node-policy set "$node" --dns off
fugue admin cluster node-policy set "$node" --lightweight-edge off
fugue admin cluster node-policy set "$node" --edge off
```

The policy PATCH supports `expected_machine_id` for a placement update. A mismatch or a concurrent role change fails closed. Explicitly revoking a suspended permission prevents its later restoration. Disabling lightweight mode does not grant permissions that were absent before migration.

Verify the saved and effective flags, both tenant and dedicated taints, workload selection, live HTTP/2 and HTTP/3, signed route readiness, DNS answers on enabled nodes and direct telemetry. A successful write only proves that intent was saved. An unreachable node may still have stale labels or executing workloads. Preserve its hold.

The managed implementation retains K3s, automatic certificate delivery, connection drain, rollout and metering. Dedicated placement removes application and builder eligibility and blocks new workload volumes through the scheduler. Existing data is never removed. The DNS and Edge roles share location metadata until both roles are off. The installed updater must support the lightweight label to reproduce it on fresh registration. The control plane repairs drift on healthy enrolled nodes.

### Independent role changes

Keep traffic selection separate from placement. Before withdrawing Edge, check both Front controllers on the node. Fleet-generated replacements require the exact hostname and `fugue.io/role.edge=true`. Legacy hostname-only Front controllers can outlive a role change. Upgrade those through the normal standby release, verified public selector, probe handoff and drain before expecting the role change to stop every Front process. Never update a selected Front template in place. Verify the absence of TCP and QUIC consumers after withdrawal. Check the DNS authority independently over UDP and TCP.

Before withdrawing DNS, verify that the node is no longer a published nameserver or delegated target and that any previous delegation has expired. After removing DNS, check the effective role and authoritative DNS workloads, then recheck the original Edge selection, response proof and Alt-Svc. Cluster-local DNS is separate from public authoritative service. When re-enabling a role, verify its credentials and readiness before restoring its public traffic.

## Existing node migration

The main CI placement job consumes changed rows only in `deploy/environments/production/edge-placement/intent.json`. Increment the generation and bind each change to the current machine, Kubernetes UID and Edge group. For runtime-backed nodes also pin `runtime` to the currently enrolled runtime ID. Bind `fromLightweight` to the verified live predecessor. Set it equal to `lightweight` to request verification alone unless an explicit driver retirement is also present. After an acknowledged transition the job can observe the previous effective roles for one inventory refresh interval. It makes at most four status reads, aborts on changes in identity, health or permissions, and never repeats a write. The app and build flags record the mixed-mode permissions, and the DNS flag is an assertion. Only the lightweight flag is written. Removing a row never decommissions anything. An unchanged row cannot undo a later admin operation. A held node is reported and left untouched. Reassess its live identity and storage on re-admission before submitting a fresh change.

Require a recent v57 or newer updater heartbeat. With this version, a placement-only change persists registration labels and taints without a K3s restart. The job serializes with traffic changes and stops at the first uncertain write or failed verification. Check the actual node policy, effective labels, taints, fleet selection and service health before any recovery. To undo a verified migration, change the lightweight flag to false in a new generation, retaining the original permission assertions and observed node identity. Never repeat an ambiguous write automatically or remove an existing volume to make a check pass.

## Retiring an unused local driver

A dedicated NoSchedule taint prevents new local LVM driver Pods and leaves a pre-existing one running. Check for attached and local volumes, pending claims, and volume groups before any retirement. Require the same enrolled Node owner on CSINode and LVMNode. Never remove storage objects. Leave the controller and all other nodes unchanged.

For an already verified lightweight node, set both placement flags to true in a new generation and add `retireIdleDriver` from `scripts.apply_edge_placement.driver_pin(ds, pod)` using the observed controller and Pod JSON. The digest binds the controller UID and generation, Pod UID, image digests and running container identities. Omit this field for ordinary changes. The job checks for an excluded Pod and a healthy controller, previews a policy/v1 eviction, repeats the identity and storage checks and submits a single eviction with UID and resourceVersion preconditions. It waits for the Pod and CSI registration to disappear and checks the existing serving witnesses before advancing. An uncertain outcome requires a new observation. Do not replay the write.

Removing the taint in a later role change allows the unchanged DaemonSet to place its driver again. Verify driver registration and actual volume group availability before scheduling storage. Restoring a role does not create volumes or provision a volume group.
