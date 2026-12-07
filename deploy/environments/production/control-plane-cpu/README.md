# Control-plane CPU scheduling

When the server's existing CPUs are contended, this declaration changes the
relative scheduling weight of `system.slice`. It does not set a hard quota,
change Pod requests, or restart k3s. `kubepods.slice` retains its own weight.
It is not a guarantee of CPU capacity or a substitute for investigating load.

Keep ordinary CI on hosted runners. The production maintenance planner
selects application TCP, external PostgreSQL controller, input-storage
maintenance and Automation Shadow handoffs from exact push inputs before
reserving the self-hosted runner. The production jobs still verify their
live predecessor, current declaration and receipt independently. Check
that those four jobs are skipped for an unrelated main push. This avoids
work on the control host without moving the remaining production runner.

Only a change to the declaration selects the production CI lane. It reuses the
exact host executor declared in the node resource policy without publishing
agent tasks. The host checks the predecessor, k3s process and readiness before
writing, then verifies the effective kernel weight, unchanged k3s process and
readiness. A verification failure attempts to restore the predecessor only
if the live weight still equals the just-published value.

After release, compare the same host's CPU pressure, slow etcd applies,
readiness and restart count with the previous period. Check public API health
and latency as well: the Kubernetes workloads share the same CPUs. To restore
the previous weight, publish a new declaration with the observed current
weight as `previousWeight` and the old weight as `weight`.
