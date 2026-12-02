# Application traffic shadow

The shadow observes committed traffic-policy changes for existing public HTTP
routes on the shared managed runtime. It does not publish routes, write DNS,
promote releases, or replace the global producer.

The queue is coalesced by app. An unchanged policy or rolled-back transaction
does not produce work. If a newer revision supersedes a pending one, the older
observation cannot overwrite the new row. No existing app is enqueued at
migration time.

The API logs `app traffic shadow worker active` after the elected worker
successfully reads the queue. For a real application change, match
`app traffic shadow` log lines using the app and revision:

- `computed`: the candidate passed the app-local checks. `elapsed_ms` is
  enqueue-to-proposal observation latency; there is no traffic change implied.
- `equivalent`: a subsequent verified full release matched the proposed
  compiled routes and the scoped ingress dependencies.
- `different`: the verified full release chose the proposed upstream IDs and
  weights but another compiled route field differed. This needs investigation.
- `baseline_changed`: the observation is not comparable; the signed ingress
  baseline changed. `already_published` also supplies no head start measurement.
- `expired`, `ineligible`, `superseded` and `invalid`: no usable comparison.

Before allowing any application-local binding to affect traffic, compare real
deploys, weighted transitions, and rollbacks. Measure public version proof
separately from shadow computation: even an equivalent proposal is not an Edge
apply receipt, a public HTTPS probe, or rollback proof.
