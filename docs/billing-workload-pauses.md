# Prepaid workload pauses

The leader Controller previews the billing ledger on a one-minute timer even if
nobody opens the billing page. This preview projects accrual in a read-only
transaction and compares the resulting balance with zero. The preview logs
workload IDs and whether a Pod was Ready. A balance at or below zero is
considered independently of the status label (including `over-cap`).

The unset default is report-only. Set `FUGUE_BILLING_PAUSE_TENANTS` in the
Controller deployment configuration: an empty value creates no holds, a
comma-separated list enrolls specific tenant IDs, and a standalone `*` enrolls
all eligible tenants, including new ones. A `*` mixed with tenant IDs never
widens enrollment. Removing a tenant or going back to report-only stops new
holds for that tenant. It does not wake already paused workloads.

For an enrolled tenant, the Controller settles the ledger using the existing
rules, then checks the current placement and Kubernetes resources. This covers
the shared paid runtime and positively priced public compute owned by another
tenant. Private, free public, and currently unmetered internal placements are
excluded. Ambiguous app placement or an in-flight operation is deferred.

A durable billing pause is separate from workspace access holds and from the
user's workload spec. Applications use the existing graceful Kubernetes
termination lifecycle. Managed PostgreSQL uses CloudNativePG hibernation and
does not delete storage. The Controller waits for positive stop evidence; a
missing or unready node does not prove its processes have stopped. Stored
images, persistent data, and domain intent are preserved. Retained storage can
still be billed under existing managed-envelope pricing.

After the settled balance becomes positive, the user can resume each verified
workload from Billing, or call
`POST /v1/billing/paused-workloads/{id}/resume`. The API checks tenant/project
access, current balance and the stop proof again. An accepted request releases
the hold; actual availability is established by the normal workload
reconciler. Top-ups alone never wake workloads.

Before enrolling tenants, verify the candidate count against live Kubernetes,
review any ambiguous placements, and test an isolated tenant through debt,
shutdown, top-up, and explicit recovery. Check the `billing pause sweep` log
for candidates, Ready workloads, new holds and errors. A report-only rollout
should show zero new holds and leave the current services running.
