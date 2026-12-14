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
Only consecutive passing windows starting at the newest count. After the
first failure, older windows are marked `not_evaluated`. A failure can mean
missing evidence or insufficient advantage. Whole-window scores do not
explain individual intervals.
Neither capture nor replay publishes an answer.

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
