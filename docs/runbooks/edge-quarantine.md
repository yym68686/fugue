# Edge Quarantine Runbook

## Trigger

Use this runbook when traffic safety or edge ranking excludes an edge because
it is unhealthy, draining, route-not-ready, TLS-not-ready, or node-quarantined.

## Read-Only Diagnosis

```bash
fugue admin edge nodes ls --json
fugue admin edge quality-shadow capture "$host" --traffic-class "$class" --path-prefix "$prefix" --dns-node-id "$dns_node" --json
fugue admin traffic-safety explain <hostname> --json
fugue admin robustness status --json
```

Confirm the `edge_id`, `edge_group_id`, route generation, TLS state, Caddy route
count, and quarantine reason.

For an eligible but slower route, use the exact serving traffic class and
normalized path prefix. Save the complete capture privately and replay it
offline with `fugue admin edge quality-shadow replay receipt.json --buckets --json`.
This verifies the receipt and any embedded DNS answer before explaining one
service. Inspect `result.blockers` and `result.comparisons` first. An empty
`buckets` array means no comparison was evaluated. Each comparison lists
completed windows newest first, with UTC bounds and an exclusive end.
The standalone capture uses the legacy diagnostic policy. It counts
consecutive passing windows from the newest and marks older windows after
the first failure as `not_evaluated`. Check the policy and comparison version
on the actual service receipt before interpreting a production decision.

For a service receipt with `latency_comparison`, inspect `paired_windows` and
`paired_guard`. The comparison uses the same signed round and client network
for both paths. The cost includes client RTT, origin RTTs and node utilization.
A fresh AppService dial consumes an extra origin RTT. Large-body and static
traffic also include the transfer time for 1 MiB. A qualifying challenger
normally needs a median saving meeting both configured margins in two of the
last three completed windows. A missing window casts no vote.

In `paired-latency-v2`, an `opposed` window clears the same margins in the
reverse direction. When votes conflict, keep the current healthy path. Check
for a persistent direction change in the next completed windows. Both
versions retain the independent failure, delivery, capacity and cooldown
checks. For global selection with only one qualified client network, two
winning windows also need to clear the absolute margin on origin RTTs.
All qualified networks and services sharing the answer must agree.

Capture and replay are read-only. A signed measurement supplies evidence
for future decisions. Confirm the verified full release, authoritative
answers and actual edge request IDs separately. When evidence expires, a
retained order must keep its original observation time and pass current
admission. Existing connections may continue using the earlier endpoint.

## Safety Rules

- Do not manually add a quarantined edge back to DNS answers.
- Use service-scoped exclusion before broad edge-group changes.
- If only one service is affected, keep the blast radius scoped to that
  hostname.

## Recovery

1. If the edge is draining or in maintenance, wait for the planned window or
   explicitly undrain after validation.
2. If route or TLS state is stale, reload LKG or desired state:

   ```bash
   fugue admin node-updater tasks create --node <node-name> --type reload-lkg-bundle
   fugue admin node-updater tasks create --node <node-name> --type refresh-desired-state
   ```

3. If node deep health is failing, follow the node DNS or stale iptables
   runbook.

## Verification

- `traffic-safety explain` shows the edge group as healthy.
- The quality receipt no longer records a quarantine hard gate for the edge.
- DNS answers contain only healthy, route-ready, TLS-ready edges.
