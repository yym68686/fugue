# Safe Zero Downtime Rollout Runbook

Safe zero downtime rollout protects user traffic by separating the old stable
release from a new candidate release. It is intentionally stronger than strict
drain: old connections are preserved, and a bad candidate is not allowed to take
over production traffic.

## Baseline service contract

Every app with a cluster Service and positive desired replicas is zero downtime
by default. Normal deploys use `RollingUpdate` with `maxUnavailable=0` and
`maxSurge=1`. If Fugue cannot validate an online plan for a running service, the
controller refuses the operation before changing Kubernetes desired state. To
authorize downtime, stop the app first, perform the maintenance change, and then
start it again.

`continuity.zero_downtime` is an advanced policy, not the switch for this
baseline guarantee. `drain_only` configures an explicit policy and `safe` adds
stable/candidate releases, canary gates, and rollback behavior. Inspect both the
configured and effective state with:

```bash
fugue app rollout policy show <app>
# zero_downtime_enabled=true
# zero_downtime_configured=false
# zero_downtime_effective=true
# zero_downtime_source=service-default
```

## Normal behavior

For an app with `continuity.zero_downtime.mode=safe`, a deploy should additionally produce:

1. `candidate_create`: Fugue creates an AppRelease with role `candidate`.
2. `candidate_ready`: the candidate runtime revision has an upstream URL and is ready.
3. `gate_check`: active probes run before real traffic.
4. `canary_shift`: candidate traffic moves to the configured step weight.
5. `canary_gate`: active probes and passive request metrics pass for that step.
6. `final_gate`: the candidate is checked once more before full promotion.
7. `promote`: candidate becomes `stable`; the old stable becomes `previous/draining`.
8. `edge_bundle_wait`: verify that eligible Edges applied the promoted target.
9. `stable_alignment`: verify the stable-Service handoff and old canonical
   connection drain. The deploy stays pending while this proof or the required
   Edge confirmation is missing. Fugue retries the same promoted release.
10. `stable_release_edge_bundle_wait`: after the canonical Service is aligned,
    verify Edge delivery again for the canonical target. The operation summary
    switches immediately to this wait; no remaining time is estimated without
    enough evidence.

If a gate fails, Fugue records `app_release_gate_failure` evidence, sets
candidate traffic to zero, marks the candidate failed, and keeps traffic on the
previous stable release.

## First checks

```bash
fugue app rollout policy show <app>
fugue app failover status <app>
fugue app image ls <app>
fugue app traffic set <app>
fugue app release attempt ls <app>
```

Expected traffic after a healthy promote:

- `mode=single`
- `stable_weight=100`
- `candidate_weight=0`
- current stable release has `rollback_target_release_id`
- previous stable release is `role=previous`, `status=draining`

The traffic policy weights are **intent**. The release and traffic API views
keep the bound target at `ready` until the current policy revision has a recorded
Edge confirmation (`traffic_delivery_verified_at`). That timestamp is historical,
not a live request guarantee. The route diagnostics distinguish a published
assignment from its consumer proof. Use the application rollout timeline with
`around=<request-or-trace-id>` when checking which release handled a particular
request; an absent origin receipt is not a delivery observation.

Expected traffic after an abort:

- `mode=single`
- `stable_weight=100`
- `candidate_weight=0`
- candidate release is `status=failed`
- release timeline has failed `gate_check`, `canary_gate`, or `final_gate`

## Debug bundle

Fetch the scoped debug bundle first:

```bash
fugue app release attempt bundle <app> --attempt <release-attempt-id>
```

Use the API-level global summary only when comparing platform-wide evidence:

```bash
curl -sS "$FUGUE_API_URL/v1/apps/<app-id>/release-attempts/<attempt-id>/debug-bundle?include_global_summary=true" \
  -H "Authorization: Bearer $FUGUE_API_KEY"
```

Do not paste secrets from bundles into tickets or chats.

## Metrics

Controller metrics expose low-cardinality safe rollout counters:

- `fugue_safe_rollout_steps_total{phase,status}`
- `fugue_app_release_gate_failures_total{confidence}`
- `fugue_safe_rollout_abort_restore_total{phase,status}`

Use these to determine whether failures are isolated to one app or systemic.

## Triage

1. If active probe failed, check candidate upstream health and probe path first.
2. If passive metrics failed, inspect release-id-scoped request facts for 5xx,
   upstream errors, TTFB, and total duration.
3. If canary traffic was shifted and then failed, verify the traffic policy has
   returned to stable-only.
4. If the old stable is still `previous/draining`, this is expected during the
   rollback window. Changing a Kubernetes Service selector moves new TCP
   connections. Existing connections may still carry requests and are allowed
   to finish. Inspect `fugue operation explain <operation-id>` for the canonical
   handoff or Edge confirmation wait and the release attempt for the exact
   evidence. Do not delete old Pods to bypass a drain.
5. If the candidate is healthy but metrics are unavailable, treat that as an
   observability gap. Do not manually promote unless active probes and direct
   request tests are clean.

## Rollback

The normal rollback is automatic: failed gates call abort and restore
stable-only traffic. Manual rollback should use AppRelease APIs or CLI commands;
do not patch edge route bundles directly unless this is an emergency recovery.

```bash
fugue app release abort <app> <candidate-release-id> --mark-failed --reason "manual rollback"
fugue app traffic set <app> --stable 100 --candidate 0 --mode single
```

After any emergency manual action, backport the intended behavior into the Fugue
repository and release through the control plane pipeline.
