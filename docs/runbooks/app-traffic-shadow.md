# Application traffic shadow

The shadow observes committed traffic-policy changes for existing public HTTP
routes on internal managed cluster runtimes, including named internal-shared
pools. The desired runtime, current runtime (when reported), and positive-weight
releases must agree; remote or migrating workloads are not eligible. The worker
does not publish routes, write DNS,
promote releases, or replace the global producer.

The shadow derives the route, Edge selection and DNS readiness changes from
one authenticated full release. A release or weight change can change the
route proof without changing any DNS values or TTLs. Every direct or alias
reference to an affected probe follows that proof, for both A and AAAA.
Unchanged sibling paths still participate in quorum. A recomputed plan never
reuses a positive observation for the predecessor's digest.

The DNS edit can be replayed against the exact signed predecessor. Its
before and after digests cover all affected records and complete target
requirements, while records, TTLs, selector and quorum are unchanged. When
available, the signed proposal is retained only as shadow evidence. It
expires no later than its verified full checkpoint and does not authorize
Edge or DNS to serve it.

The queue is coalesced by app. An unchanged policy or rolled-back transaction
does not produce work. If a newer revision supersedes a pending one, the older
observation cannot overwrite the new row. No existing app is enqueued at
migration time.
PostgreSQL notifications wake the worker on commit. The worker polls for due
work every five seconds when notifications are absent or unavailable.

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

Production activation requires a durable publisher that atomically compares
the desired policy revision, predecessor and live assignment before selection.
Require exact Edge apply receipts and fresh successor DNS proofs for every
affected record, including aliases and both address families where declared.
The controller must not drain the old release until ingress confirms the
transition; expiry or restart must not restore a drained release. Independent
Cell, static Edge and hosted authorities must remain on their existing paths
unless explicitly supported and verified.
