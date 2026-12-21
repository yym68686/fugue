package store

import (
	"errors"
	"testing"
	"time"

	sc "fugue/internal/storagecapacity"
	"fugue/internal/testkit"
)

func TestStoragePilotAdmissionPostgres(t *testing.T) {
	n, a := accountFixture(t)
	ctx, s, runtime := t.Context(), n.s, a.policy.Runtime
	b := nodeTenant(t, s, "second", 60)
	original := testkit.Must(s.ReviewStoragePolicy(ctx, runtime, nil))(t)
	if original.Registered != 1 || original.Ready != 1 || original.Placement != "account_node" || len(original.Blockers) != 0 {
		t.Fatalf("initial policy: %+v", original)
	}
	current := original.Current
	current.Include, current.Percent = sc.PilotTenants{a.policy.Tenant}, 0
	u := sc.PolicyUpdate{Policy: current, Preview: true}
	preview := testkit.Must(s.ReviewStoragePolicy(ctx, runtime, &u))(t)
	if preview.Digest == "" || preview.Eligible != 1 || preview.Changed == 0 {
		t.Fatal("pilot preview failed to narrow the cohort")
	}
	if c := testkit.Must(s.ReviewStoragePolicy(ctx, runtime, nil))(t); c.Current.Include != nil || c.Current.Revision != original.Current.Revision {
		t.Fatal("preview changed the live cohort")
	}
	u.Preview, u.Digest = false, preview.Digest
	u.Policy.Include = sc.PilotTenants{b.policy.Tenant}
	if _, err := s.ReviewStoragePolicy(ctx, runtime, &u); err == nil {
		t.Fatal("different tenant accepted at same cohort size")
	}
	u.Policy = current
	applied := testkit.Must(s.ReviewStoragePolicy(ctx, runtime, &u))(t)
	if applied.Current.Revision != current.Revision+1 || !applied.Current.AccountsEnabled(a.policy.Tenant) || applied.Current.AccountsEnabled(b.policy.Tenant) {
		t.Fatal("reviewed selection was not committed")
	}
	later := nodeTenant(t, s, "created-later", 60)
	for _, f := range []*capacityFixture{b, later} {
		if c := testkit.Must(s.AccountStorageCapacity(ctx, f.policy.Tenant))(t); c.Runtime != "" || c.Default || c.CanJoin {
			t.Fatal("unapproved workspace could join the pilot")
		}
		if _, quote := f.accountRequest(t, 1); quote.Executable || quote.Digest != "" || quote.Blocker == nil {
			t.Fatal("unapproved workspace obtained a quote")
		}
	}
	if c := testkit.Must(s.AccountStorageCapacity(ctx, a.policy.Tenant))(t); c.State != "unconfigured" || c.Capacity != 0 || c.CanJoin {
		t.Fatal("pilot selection bought storage")
	}
	a.purchase(t, 10)
	n.deliver(t, 2*storageGiB)
	testkit.Must(a.createMember("permitted"))(t)
	var isolated bool
	err := s.db.QueryRowContext(ctx, `SELECT NOT (policy_snapshot ?| ARRAY['included_tenants','excluded_tenants'])
 AND policy_snapshot->>'rollout_percent'='0' AND policy_revision=(policy_snapshot->>'revision')::bigint
 FROM fugue_storage_bindings WHERE tenant_id=$1 AND layout_version=3`, a.policy.Tenant).Scan(&isolated)
	mustNoErr(t, err)
	if !isolated {
		t.Fatal("a volume retained a runtime-wide rollout selector or lost its revision")
	}
	if _, err := b.createMember("excluded"); err == nil {
		t.Fatal("excluded neighbor joined the account domain")
	}

	// A fresh measurement by itself is insufficient after the platform
	// attachment has gone away. Existing consumption remains accounted.
	_, err = s.db.ExecContext(ctx, "UPDATE fugue_node_updaters SET capabilities_json='[]' WHERE id=$1", n.id)
	mustNoErr(t, err)
	read := testkit.Must(s.ReviewStoragePolicy(ctx, runtime, nil))(t)
	if read.Registered != 1 || read.Ready != 0 || len(read.Blockers) == 0 || read.Blockers[0].Code != "storage_pool_unavailable" {
		t.Fatalf("detached device still ready: %+v", read)
	}
	if c := testkit.Must(s.AccountStorageCapacity(ctx, a.policy.Tenant))(t); c.CanJoin || c.Capacity != 10*storageGiB {
		t.Fatal("detached device allowed a member or lost the contract")
	}
	if _, err := a.createMember("detached"); err == nil {
		t.Fatal("second writer admitted after authority loss")
	}
	u.Policy = read.Current
	u.Policy.Include = sc.PilotTenants{b.policy.Tenant}
	u.Preview = true
	change := testkit.Must(s.ReviewStoragePolicy(ctx, runtime, &u))(t)
	u.Preview, u.Digest = false, change.Digest
	var block *sc.Blocker
	if _, err := s.ReviewStoragePolicy(ctx, runtime, &u); !errors.As(err, &block) || block.Code != "storage_pool_unavailable" {
		t.Fatalf("same-size cohort substitution should require a valid device: %v", err)
	}
	u.Policy = read.Current
	u.Policy.Include = sc.PilotTenants{}
	u.Preview = true
	u.Digest = testkit.Must(s.ReviewStoragePolicy(ctx, runtime, &u))(t).Digest
	u.Preview = false
	stopped := testkit.Must(s.ReviewStoragePolicy(ctx, runtime, &u))(t)
	if stopped.Eligible != 0 || stopped.Current.Include == nil {
		t.Fatal("could not withdraw pilot after device loss")
	}
}

func TestStorageRolloutIgnoresExhaustedAccountPool(t *testing.T) {
	n, a := accountFixture(t)
	a.purchase(t, 160)
	n.deliver(t, storageGiB)
	status := testkit.Must(n.s.ReviewStoragePolicy(t.Context(), a.policy.Runtime, nil))(t)
	if status.Registered != 1 || status.Ready != 0 || len(status.Blockers) == 0 {
		t.Fatal("fully committed account capacity offered as new headroom")
	}
	if c := testkit.Must(n.s.AccountStorageCapacity(t.Context(), a.policy.Tenant))(t); c.Capacity != 160*storageGiB || !c.CanJoin {
		t.Fatal("an existing paid account lost its own unconsumed space")
	}
}

func TestStorageVerificationRequiresAcknowledgedRevision(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	ctx := t.Context()
	n := nodeFixture(t, s, "ordering")
	n.transition(t, "draining")
	// Move the last node observation within the normal freshness
	// window but behind the database clock. Both copies must agree.
	earlier := time.Now().UTC().Add(-5 * time.Second)
	_, err := s.db.ExecContext(ctx, `UPDATE fugue_storage_node_pools
 SET observed_at=$2, snapshot=jsonb_set(snapshot,'{observed_at}',to_jsonb($2::timestamptz))
 WHERE pool_id=$1`, n.pool.ID, earlier)
	mustNoErr(t, err)
	before := n.pool
	n.transition(t, "verifying")
	ready := sc.PoolUpdate{Revision: n.pool.Revision, Fingerprint: n.pool.Fingerprint,
		Limits: n.pool.Limits, State: "ready", Evidence: "isolated review"}
	if n.pool.Allocation <= before.Allocation {
		t.Fatal("verification did not invalidate in-flight inventory")
	}
	notReady := func() {
		t.Helper()
		_, err := s.ConfigureStorageNodePool(ctx, n.pool.ID, ready)
		var b *sc.Blocker
		if !errors.As(err, &b) || b.Code != "storage_evidence_stale" {
			t.Fatalf("an unacknowledged scan must not promote a device: %v", err)
		}
	}
	notReady()
	// Even a delayed scan timestamped in the future cannot stand in
	// for a fresh scan made after the updater receives this review.
	probe := n.part
	probe.Sequence++
	probe.Allocation = before.Allocation
	probe.Snapshot.At = time.Now().UTC().Add(time.Second)
	probe.Digest = probe.Checksum()
	res := testkit.Must(s.ReportStorageInventory(ctx, n.id, probe))(t)
	if res.Published != before.Sequence || res.Allocation != n.pool.Allocation {
		t.Fatal("old allocation was published or returned the wrong revision")
	}
	notReady()
	probe.Sequence++
	probe.Allocation = res.Allocation
	probe.Snapshot.At = earlier.Add(time.Second)
	probe.Digest = probe.Checksum()
	res = testkit.Must(s.ReportStorageInventory(ctx, n.id, probe))(t)
	if res.Published != probe.Sequence {
		t.Fatal("a fresh scan from a slow node was not published")
	}
	got := testkit.Must(s.ConfigureStorageNodePool(ctx, n.pool.ID, ready))(t)
	if got.State != "ready" || got.Sequence != probe.Sequence {
		t.Fatal("fresh proof could not be used")
	}
}

func TestStorageRolloutBindsPoolRevisionAndLivePlatformRole(t *testing.T) {
	n, a := accountFixture(t)
	s, ctx, runtime := n.s, t.Context(), a.policy.Runtime
	current := testkit.Must(s.ReviewStoragePolicy(ctx, runtime, nil))(t).Current
	pilot := current
	pilot.Percent, pilot.Include = 0, sc.PilotTenants{a.policy.Tenant}
	update := sc.PolicyUpdate{Policy: pilot, Preview: true}
	reviewed := testkit.Must(s.ReviewStoragePolicy(ctx, runtime, &update))(t)
	n.transition(t, "draining")
	n.transition(t, "verifying")
	n.report(t)
	n.transition(t, "ready")
	update.Preview, update.Digest = false, reviewed.Digest
	if _, err := s.ReviewStoragePolicy(ctx, runtime, &update); err == nil {
		t.Fatal("confirmation accepted a different operator approval")
	}
	// The updater retains its capability and its last scan stays fresh.
	// Revoking the associated platform key must nevertheless block new orders.
	_, err := s.db.ExecContext(ctx, `UPDATE fugue_node_keys SET status='revoked'
 WHERE id=(SELECT node_key_id FROM fugue_node_updaters WHERE id=$1)`, n.id)
	mustNoErr(t, err)
	status := testkit.Must(s.ReviewStoragePolicy(ctx, runtime, nil))(t)
	if status.Current.Revision != current.Revision || status.Ready != 0 || status.Registered != 1 {
		t.Fatal("a fresh observation survived revocation as a placement candidate")
	}
	if _, quote := a.accountRequest(t, 1); quote.Executable || quote.Digest != "" {
		t.Fatal("order offered on a revoked device")
	}
	if _, err := s.PendingAccountStorage(ctx, n.id, 1); err == nil {
		t.Fatal("revoked provider could receive storage work")
	}
}
