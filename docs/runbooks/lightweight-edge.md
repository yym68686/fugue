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
