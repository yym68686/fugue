# Standalone Edge maintenance

A single native publisher owns push-triggered transitions. The manager verifies
the Git predecessor and the installed writer before opening a serialized
attempt. The host lane archives inventory before making a decision. Use
separate pushes and wait for each verified outcome. Scheduled passes cannot
replay enrollment, change maintenance policy or issue a host task.

## Establish independent trust

Use this path only for an already fenced, admitted installation whose original
issuer cannot authorize an in-band upgrade. For new hosts use ordinary
enrollment. Before changing authority, preserve the signed fence and accepted
listener receipts and pin those exact completed records in the API. Bind the
new manager digest to that fence. Qualify a native package and verify both the
installer and package via the independent TLS endpoint.

A new generation of the Fleet enrollment declaration with schema
`fugue.edge-host-admin/v1` and action `rebind-host` names the machine, fence,
observation, existing manager, updater and public key hashes, selected launch
document hashes, committed journal, successor installer and signed package.
The native publisher verifies the paired inventory, registration, live
listener and completed history. Its `registration.json` authorizes one
specific transition for at most fifteen minutes. It does not prove installation.

The owner uses the independent administration channel to run the exact
reviewed `scripts/edge_host_rebind.py` from that push on the target as root.
Supply the commit, base64 DER command public key and **separately trusted**
package public key as arguments and the registration on stdin. Never copy
private keys, an installer, or a locally built binary to the host. Downloads
come only from the independently pinned platform endpoint. This recovery
cannot operate through the old updater or change the Edge generation.

The receiver pauses only the update timer, refuses an active task, locks
ownership and persists the previous files and signed subject under the
host state directory. It pins the exact existing launch before replacing
the manager, public key and updater. It verifies launch as the service user,
checks the selected listener and updater receipt pointers, and resumes the
timer. A failed local check restores the predecessor in reverse order.
Following a power loss or an ambiguous channel failure, inspect hashes,
timer, launch and live selection over the independent channel before any
further action. Preserve the journal and cluster fence. Never infer a
successful switch from a partial backup or from authorization alone.

Require a fresh heartbeat from the expected updater and `verify-host` with
the new manager and the same selected package. Check H2 and H3 against the
current listener and verify the signed checkpoint before withdrawal.

## Maintenance and private dispatch

Use `exclude-dns` or `restore-dns` in that enrollment schema with the machine,
fence, observation and exact active producer pin. Only a plain maintenance
hold on that sender can change. The status endpoint reports the selected
producer and full publication, pending gray and positive verification status.
A signed command pins the listener, boot, updater, pair, producer, serving
full and evidence hash. The API derives immutable inputs, compares paired
runtime captures and checks the registration again under the publication
transaction. Existing quota, recovery, routing and diversity constraints stay
in force. The publisher checks the selected full, DNS answers, SSH coverage
and the two public transports separately.

1. Exclude through the native maintenance action. Check the verified full
   and both serving authorities before issuing `withdraw-host`.
2. Verify withdrawal with `verify-host`. Wait for DNS and HTTP/3 discovery
   leases to expire and for zero live requests, TCP and QUIC sessions.
   A previously excluded sender uses the conservative maximum DNS lifetime.
3. When changing the paired Worker, prepare only the unselected slot.
   Promote the pinned Worker through Fleet, check public dispatch and then
   change the private gateway assignment against its exact predecessor.
   Preserve the rollback slot.
4. Use `switch-engine` for a qualified generation. Check the observed
   process, both transports, surviving route and signed confirmation.
   For an unresolved handoff use `restore-host` bound to its transaction
   and observation. Never advance a generation to hide an unresolved result.
5. Use `resume-host` and confirm HTTP/3 discovery while the endpoint is
   still held. Restore DNS through the dedicated action and verify both
   authority plans and real requests. An administrative receipt alone
   does not establish successful tenant dispatch.

A transport failure after a write leaves the result uncertain. Read back
the original operation, producer fences and actual consumers before planning
any new action. Do not retry a push blindly or substitute an Actions job.

## An observation superseded by another push

A failed push remains a barrier. If main advanced after an already withdrawn
host accepted only a short maintenance observation, first check the actual
updater receipts, the signed prior withdrawal, the selected listener and DNS.
If any admission, activation or unresolved task exists, do not use this path.

Publish an identical `verify-host` declaration under the next generation.
With the timer paused and service inactive, use the reviewed successor's
`scripts/reconcile_superseded_observation.py` from the blocked management
checkout. Verify its exact bytes against that main revision before execution.
Pass the blocked commit and replacement commit to inspect. Only after checking
the report, use `--apply` with those same arguments under the poll lock.
Restore the timer. This records the expired read as superseded, leaving
the failed evidence intact. The program cannot publish any host command,
mark a verification as successful or advance beyond the expired read.
The next commit still needs normal publication. The replacement observation
must independently establish withdrawal, idle connections and discovery
expiry before a handoff. Never apply this procedure to an ambiguous write.
