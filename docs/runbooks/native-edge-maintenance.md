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

An inspection can also follow a previous signed, withdrawn inspection.
An archived preflight between them is admissible only when both copies of
the coordinator exchange agree, the exact installed tree, first-parent
history and unissued build verify, and the sealed inventory, last completed
task and current signed checkpoint refer to the same predecessor. An
expired `maintain` must return that identical selection. Require a newer
independent heartbeat, the same boot and listener, and a continuing DNS
hold. This settlement writes only the original attempt and its cursor.
It neither replaces the installed publisher nor signs a result.

The artifact client can read updater registration or a task again once
on timeout, temporary DNS failure or disconnect. Only a bodyless GET is
eligible. Both socket timeouts and the pause share the configured budget.
The diagnostic records the phase and failure category without the URL
query or response. Certificate, HTTP, payload and identity failures stop
that read. A command POST has one attempt, even on a lost response.

## A test-only change blocked a native inspection before dispatch

The installed coordinator checks its tree and both tools' direct package
inputs before recording a Fleet attempt. A regular, non-executable Go test
file in one of those packages is outside the installed program. Git modes,
symlinks, subdirectories, embedded assets and the entire installed publisher
tree remain pinned. Keep Go test files out of runtime embed patterns. The
cluster build still runs package tests. If the publisher reports
`fleet_publisher_changed`, review its installed and requested commits and
the reported files before a controlled upgrade.

For an older coordinator that stopped at this check, inspect the native
record, the actual process, the last successful task and the signed host
checkpoint. The following procedure is restricted to a withdrawn Edge with
an unchanged, repeated `verify-host` observation. It cannot recover a
partial writer, activate a slot, grant discovery or attest a drain.

1. Confirm the direct child of the failed commit is current main. It must
   pair the reviewed coordinator correction with a new observation of the
   identical host generation. The old record must contain only the complete
   preflight build and the validating marker. A scheduled run with even an
   empty attempt directory requires separate investigation.
2. In an owner-authorized management window, pause the timer and wait for
   the service to exit. Leave the management checkout at the blocked revision.
   Fetch and verify the exact successor from origin. Extract the following
   Git inputs into an empty root-only directory outside the checkout and
   verify the files against that revision. The API helpers and versioned
   wire contract are imported by the standard Fleet validators.

   ~~~sh
   git archive "$successor" -- deploy/native scripts 'internal/api/*.py' \
     internal/releasequery/edge_v1.json deploy/releases/edge-groups.json |
     tar -xf - -C "$reviewed"
   ~~~

   Run the following command from the blocked checkout with
   `reviewed` set to the root of that directory. The isolated interpreter
   loads only the reviewed modules and standard system packages.

   ~~~sh
   python3 -I -B -c 'import runpy,sys
   sys.path.insert(0, sys.argv.pop(1))
   runpy.run_module("scripts.recover_native_fleet_preflight", run_name="__main__")' \
     "$reviewed" "$installed" "$blocked" "$successor"
   ~~~

3. Compare the printed hashes, job and policy to the intended predecessor.
   Only for that approved repair, run the same command with `--apply`.
   The existing poll lock protects the exchange. The original tool hashes,
   keys, units and release records stay in place. Keep the previous publisher
   directory and the repair record under `publisher-upgrades`.
4. Before restarting the timer, check the installed tree, cursor, schedule
   and supersession readback. The old observation has outcome
   `superseded preflight`. A stopped process or partial exchange requires
   inspection of the saved directory and cursor before restarting. Never
   roll a committed cursor back. A failure before cursor commit restores
   the predecessor on a normal exception.
5. The timer builds and verifies the successor. Require a fresh signed
   receipt, discovery expiry and live traffic checks as usual. The
   coordinator-only exchange provides no verification of the successor.
