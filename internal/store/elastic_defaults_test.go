package store

import (
	"testing"

	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
	"fugue/internal/testkit"
)

func TestElasticDefaultPilotAndImport(t *testing.T) {
	ctx := t.Context()
	s := newStoreTestDatabase(t, "")
	n := nodeFixture(t, s, "qualified")
	f := nodeTenant(t, s, "approved", 30)
	outside := nodeTenant(t, s, "other", 30)
	// Mirror the API's defaulted class marker, including for requests outside
	// the pilot where the legacy movable RWO path requires a fallback class.
	create := func(owner *capacityFixture, name, size string) (model.App, error) {
		spec := model.AppSpec{RuntimeID: owner.policy.Runtime, Image: "registry.example/test:1", Replicas: 1,
			PersistentStorage: &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, StorageClassName: model.AppStorageClassFugueWorkspaceRWO, DefaultedClass: true, StorageSize: size, Mounts: []model.AppPersistentStorageMount{{Kind: "directory", Path: "/data"}}}}
		return s.CreateApp(owner.policy.Tenant, owner.project.ID, name, "", spec)
	}
	legacy := testkit.Must(create(f, "old", "1Gi"))(t)
	n.policy(t, "default", 256<<20)
	p := testkit.Must(s.ReviewStoragePolicy(ctx, f.policy.Runtime, nil))(t).Current
	p.Percent, p.Include = 0, sc.PilotTenants{f.policy.Tenant}
	change := sc.PolicyUpdate{Preview: true, Policy: p}
	proposal := testkit.Must(s.ReviewStoragePolicy(ctx, p.Runtime, &change))(t)
	change.Preview, change.Digest = false, proposal.Digest
	testkit.Must(s.ReviewStoragePolicy(ctx, p.Runtime, &change))(t)
	if testkit.Must(s.GetApp(legacy.ID))(t).Spec.PersistentStorage.CapacityManaged() {
		t.Fatal("changed an existing storage contract")
	}
	if testkit.Must(create(outside, "outside", "1Gi"))(t).Spec.PersistentStorage.CapacityManaged() {
		t.Fatal("rollout escaped its cohort")
	}
	for i, size := range []string{"256Mi", "512Mi", "1Gi", "1Gi", "3Gi", "10Gi"} {
		names := []string{"quarter", "half", "one", "another", "three", "ten"}
		a := testkit.Must(create(f, names[i], size))(t)
		b := nodeActive(t, s, a)
		want := testkit.Must(model.ParseStorageBytes(size))(t)
		if b.Limit != want || b.Reserved != 0 || b.Class() != sc.NodeElasticClass || b.Placement.Source != "runtime_default" || b.Claim == "" {
			t.Fatalf("bad automatic contract %+v", b)
		}
	}
	spec := model.AppSpec{Image: "registry.example/test:1", RuntimeID: f.policy.Runtime, Replicas: 1}
	app := testkit.Must(s.CreateApp(f.policy.Tenant, f.project.ID, "build", "", spec))(t)
	if app.Spec.PersistentStorage != nil {
		t.Fatal("invented a volume")
	}
	ps := &model.AppPersistentStorageSpec{StorageSize: "1Gi", StorageClassName: "legacy", DefaultedClass: true, Mode: model.AppPersistentStorageModeMovableRWO, Mounts: []model.AppPersistentStorageMount{{Kind: "directory", Path: "/data"}}}
	desired := app.Spec.DeepCopy()
	desired.PersistentStorage = ps
	source := model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/workload", BuildStrategy: model.AppBuildStrategyBuildpacks}
	queue := func() (model.Operation, error) {
		spec := desired.DeepCopy()
		return s.CreateOperation(model.Operation{Type: model.OperationTypeImport, AppID: app.ID, TenantID: app.TenantID, DesiredSpec: &spec, DesiredSource: &source})
	}
	view := testkit.Must(s.TenantStorageCapacity(ctx, app.TenantID))(t)
	op := testkit.Must(queue())(t)
	persisted := testkit.Must(s.GetOperation(op.ID))(t)
	storePS := persisted.DesiredSpec.PersistentStorage
	if storePS.StorageReservation != "0" || storePS.StorageClassName != sc.NodeElasticClass || storePS.ClaimName != "" {
		t.Fatal("lost import intent or allocated before build")
	}
	after := testkit.Must(s.TenantStorageCapacity(ctx, app.TenantID))(t)
	if after.Budget.Authorized != view.Budget.Authorized || len(after.Bindings) != len(view.Bindings) {
		t.Fatal("queued build acquired a grant")
	}
	testkit.Must(cancelOperationForTest(s, op, "finish isolated build"))(t)
	n.transition(t, "draining")
	if _, err := queue(); err == nil {
		t.Fatal("queued build with no eligible volume backend")
	}
	if _, err := create(f, "cannot-fallback", "1Gi"); err == nil {
		t.Fatal("silently fell back to thick storage")
	}
	ps.DefaultedClass = false
	op = testkit.Must(queue())(t)
	if ps := op.DesiredSpec.PersistentStorage; ps.StorageReservation != "" || ps.StorageClassName != "legacy" {
		t.Fatal("changed explicit class")
	}
}
