package store

import (
	"errors"
	"testing"

	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
	"fugue/internal/testkit"
)

func TestElasticDefaultDoesNotRebaseOntoCompetingVolume(t *testing.T) {
	base := model.AppSpec{Image: "registry.example/test:1", Replicas: 1}
	desired := base.DeepCopy()
	desired.PersistentStorage = &model.AppPersistentStorageSpec{StorageClassName: model.AppStorageClassFugueWorkspaceRWO, DefaultedClass: true}
	current := base.DeepCopy()
	current.PersistentStorage = &model.AppPersistentStorageSpec{ClaimName: "other"}
	req := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired}
	if err := rebaseImportDeployConfiguration(&req, model.App{Spec: current}, &base); !errors.Is(err, ErrConflict) {
		t.Fatalf("merged the first-volume request into a concurrent claim: %v", err)
	}
}

func TestElasticDefaultFirstTenantDeploySurvivesRebase(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	n := nodeFixture(t, s, "tenant")
	n.policy(t, "default", 256<<20)
	owner := nodeTenant(t, s, "owner", 10)
	legacy := model.AppStorageClassFugueWorkspaceRWO
	for _, tc := range []struct {
		name      string
		defaulted bool
	}{
		{"omitted", true},
		{"pinned", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := model.AppSpec{Image: "registry.example/test:1", RuntimeID: owner.policy.Runtime, Replicas: 1}
			app := testkit.Must(s.CreateApp(owner.policy.Tenant, owner.project.ID, tc.name, "", base))(t)
			desired := app.Spec.DeepCopy()
			desired.PersistentStorage = &model.AppPersistentStorageSpec{
				StorageSize: "1Gi", StorageClassName: legacy, DefaultedClass: tc.defaulted, Mode: model.AppPersistentStorageModeMovableRWO,
				Mounts: []model.AppPersistentStorageMount{{Kind: "directory", Path: "/data"}},
			}
			request := model.Operation{Type: model.OperationTypeDeploy, AppID: app.ID, TenantID: app.TenantID, DesiredSpec: &desired}
			op := testkit.Must(s.CreateDeployOperationFromBaseline(request, app.Spec))(t)
			queued := testkit.Must(s.GetOperation(op.ID))(t)
			running := testkit.Must(s.RebaseDeployOperationForExecution(op.ID))(t)
			for _, snapshot := range []model.Operation{queued, running} {
				ps := snapshot.DesiredSpec.PersistentStorage
				if tc.defaulted {
					if !firstStorageDeploy(snapshot) || ps.StorageClassName != sc.NodeElasticClass || ps.StorageReservation != "0" ||
						ps.ClaimName == "" || ps.ClaimName != op.DesiredSpec.PersistentStorage.ClaimName {
						t.Fatalf("first deployment lost automatic selection or claim identity: %+v", ps)
					}
				} else if ps.StorageClassName != legacy || ps.CapacityManaged() {
					t.Fatalf("overrode an explicit choice: %+v", ps)
				}
			}
		})
	}
}

func TestElasticDefaultNewImportQuotesBeforeBuild(t *testing.T) {
	ctx := t.Context()
	s := newStoreTestDatabase(t, "")
	n := nodeFixture(t, s, "import")
	f := nodeTenant(t, s, "owner", 60)
	n.policy(t, "default", 256<<20)
	create := func(name string, replicas int, source model.AppSource) (model.App, error) {
		spec := model.AppSpec{RuntimeID: f.policy.Runtime, Replicas: replicas,
			PersistentStorage: &model.AppPersistentStorageSpec{StorageSize: "50Gi",
				Mounts: []model.AppPersistentStorageMount{{Kind: "directory", Path: "/data"}}}}
		return s.CreateImportedAppWithoutRoute(f.policy.Tenant, f.project.ID, name, "", spec, source)
	}
	image := model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "registry.example/test:1"}
	repo := model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/workload", BuildStrategy: model.AppBuildStrategyBuildpacks}
	first := testkit.Must(create("image", 1, image))(t)
	second := testkit.Must(create("source", 1, repo))(t)
	for _, app := range []model.App{first, second} {
		b := nodeActive(t, s, app)
		if !b.Placement.IntentOnly || b.Placement.Source != "runtime_default" || b.Class() != sc.NodeElasticClass ||
			b.Authorized() != 0 || b.Placement.Target != 0 || b.Limit != 50<<30 || b.Reserved != 0 || b.Claim == "" {
			t.Fatalf("bad import intent %+v", b)
		}
	}
	if nodeActive(t, s, first).Claim == nodeActive(t, s, second).Claim {
		t.Fatal("independent volumes share a claim")
	}
	n.transition(t, "draining")
	for _, source := range []model.AppSource{image, repo} {
		_, err := create("blocked", 1, source)
		var b *sc.Blocker
		if !errors.As(err, &b) || b.Code != "storage_pool_unavailable" || b.RetryOwner != "platform" || b.ObservedAt == nil {
			t.Fatalf("unexpected result for import with no available pool: %v", err)
		}
	}
	b := nodeActive(t, s, first)
	if err := s.AssignStorage(ctx, first, b, n.pool.Device.Node, n.pool.Device.NodeUID); err == nil {
		t.Fatal("assigned after the only pool stopped accepting volumes")
	}
	if got := nodeActive(t, s, first); !got.Placement.IntentOnly || got.Authorized() != 0 {
		t.Fatal("failed assignment retained an authorization")
	}
	cold := testkit.Must(create("stopped", 0, image))(t)
	if b := nodeActive(t, s, cold); !b.Placement.IntentOnly || b.Authorized() != 0 {
		t.Fatal("a stopped app requested a grant")
	}
	n.transition(t, "verifying")
	n.report(t)
	n.transition(t, "ready")
	ready := n.materialize(t, first, "first-pvc")
	if ready.Claim != b.Claim || ready.Placement.IntentOnly || ready.Placement.Confirmed == 0 || ready.Authorized() >= ready.Limit {
		t.Fatalf("expected original claim with only a confirmed startup grant, got %+v", ready)
	}
	if got := nodeActive(t, s, second); got.Authorized() != 0 || got.Placement.Domain != "" {
		t.Fatal("grant leaked to the pending import")
	}
}

func TestElasticDefaultNewImportRequiresStartupBudget(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	n := nodeFixture(t, s, "budget")
	n.policy(t, "default", 256<<20)
	owner := nodeTenant(t, s, "owner", 1)
	testkit.Must(owner.create("reserved", "1Gi", "1Gi"))(t)
	source := model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "registry.example/test:1"}
	spec := model.AppSpec{RuntimeID: owner.policy.Runtime, Replicas: 1, PersistentStorage: &model.AppPersistentStorageSpec{
		StorageSize: "1Gi", Mounts: []model.AppPersistentStorageMount{{Kind: "directory", Path: "/data"}}}}
	_, err := s.CreateImportedAppWithoutRoute(owner.policy.Tenant, owner.project.ID, "blocked", "", spec, source)
	var reason *sc.Blocker
	if !errors.As(err, &reason) || reason.Code != "storage_grant_exhausted" {
		t.Fatalf("expected the same budget check as a direct launch, got %v", err)
	}
	ledger := testkit.Must(s.TenantStorageCapacity(t.Context(), owner.policy.Tenant))(t)
	if len(ledger.Bindings) != 1 || ledger.Budget.Authorized != storageGiB {
		t.Fatal("refused import left a binding or changed the existing guarantee")
	}
}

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
