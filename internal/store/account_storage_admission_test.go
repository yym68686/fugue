package store

import (
	"errors"
	"testing"
	"time"

	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
	"fugue/internal/testkit"
)

func TestAccountStorageImageAdmission(t *testing.T) {
	n, f := accountFixture(t)
	s, tenant := f.s, f.policy.Tenant
	direct := model.AppSpec{RuntimeID: f.policy.Runtime, Image: "registry.example/app:1", Replicas: 1, Ports: []int{8080}}
	app := testkit.Must(s.CreateApp(tenant, f.project.ID, "direct", "", direct))(t)
	src := model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "registry.example/app:2"}
	if testkit.Must(s.HasAccountStorage(t.Context(), tenant))(t) {
		t.Fatal("changed legacy image import")
	}
	f.purchase(t, 50)
	check := func(err error) {
		t.Helper()
		var b *sc.Blocker
		if !errors.As(err, &b) || b.Code != "storage_account_image_budget_required" {
			t.Fatalf("expected managed image blocker, got %v", err)
		}
	}
	for i := 0; i < 2; i++ {
		if !testkit.Must(s.HasAccountStorage(t.Context(), tenant))(t) {
			t.Fatal("stateless image import would use retention")
		}
		_, err := s.CreateImportedAppWithoutRoute(tenant, f.project.ID, "mirror", "", direct, src)
		check(err)
		_, err = s.UpdateAppOriginSource(app.ID, src)
		check(err)
		_, err = s.CreateOperation(model.Operation{Type: model.OperationTypeImport, TenantID: tenant, AppID: app.ID, DesiredSource: &src, DesiredSpec: &direct})
		check(err)
		if i == 0 {
			n.deliver(t, 0)
		}
	}
	_ = testkit.Must(s.CreateOperation(model.Operation{Type: model.OperationTypeDeploy, TenantID: tenant, AppID: app.ID, DesiredSpec: &direct}))(t)
}

func TestAccountStorageImportOrderRace(t *testing.T) {
	_, f := accountFixture(t)
	s, tenant := f.s, f.policy.Tenant
	app := testkit.Must(s.CreateApp(tenant, f.project.ID, "external", "", model.AppSpec{RuntimeID: f.policy.Runtime, Image: "registry.example/app:1", Replicas: 1, Ports: []int{8080}}))(t)
	r, q := f.accountRequest(t, 60)
	src := model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "registry.example/app:2"}
	gate := make(chan struct{})
	results := make(chan error, 2)
	go func() {
		<-gate
		_, err := s.CreateOperation(model.Operation{Type: model.OperationTypeImport, TenantID: tenant, AppID: app.ID, DesiredSource: &src, DesiredSpec: &app.Spec})
		results <- err
	}()
	go func() {
		<-gate
		_, err := s.ChangeAccountStorage(t.Context(), r, q.Digest, `"`+q.Digest+`"`, testAccountPlacement)
		results <- err
	}()
	close(gate)
	successes := 0
	for range 2 {
		err := <-results
		var b *sc.Blocker
		if err == nil {
			successes++
		} else if !errors.As(err, &b) || b.Code != "storage_account_image_budget_required" {
			t.Fatalf("unexpected race error %v", err)
		}
	}
	if successes != 1 {
		t.Fatalf("expected one winner, got %d", successes)
	}
}

func TestAccountStorageProofAndOrderConflict(t *testing.T) {
	n, f := accountFixture(t)
	s, tenant, ctx := f.s, f.policy.Tenant, t.Context()
	r, q := f.accountRequest(t, 60)
	const k = "capacity"
	approve := func(in sc.AccountRequest, key string) error {
		_, err := s.ChangeAccountStorage(ctx, in, key, `"`+in.Digest+`"`, testAccountPlacement)
		return err
	}
	for _, mutate := range []func(*sc.AccountRequest){
		func(in *sc.AccountRequest) { in.TargetTotal++ },
		func(in *sc.AccountRequest) { in.Expires = time.Now().Add(-time.Minute) },
		func(in *sc.AccountRequest) { in.AllowIncrease = !in.AllowIncrease },
		func(in *sc.AccountRequest) { in.Node = "unknown" },
	} {
		changed := r
		mutate(&changed)
		if err := approve(changed, k); err == nil {
			t.Fatal("modified quote accepted")
		}
	}
	if !q.Executable || q.FileLimit == 0 {
		t.Fatal("empty quote")
	}
	start := make(chan struct{})
	errs := make(chan error, 2)
	for _, key := range []string{k, k + "-2"} {
		go func() { <-start; errs <- approve(r, key) }()
	}
	close(start)
	if a, b := <-errs, <-errs; (a == nil) == (b == nil) {
		t.Fatalf("expected one order, got %v, %v", a, b)
	}
	n.deliver(t, storageGiB)
	for _, lower := range []int64{0, 1, 59, 60} {
		preview := true
		if _, err := s.ChangeAccountStorage(ctx, sc.AccountRequest{Tenant: tenant, Runtime: r.Runtime, Capacity: lower, Preview: &preview}, "", "", testAccountPlacement); err == nil {
			t.Fatal("unsafe shrink or zero quota accepted")
		}
	}
	if _, err := s.UpdateTenantBilling(tenant, model.BillingResourceSpec{StorageGibibytes: 59}); err == nil {
		t.Fatal("billing bypassed delivered quota")
	}
	updated := testkit.Must(s.UpdateTenantComputeCap(tenant, model.BillingResourceSpec{CPUMilliCores: 3900, MemoryMebibytes: 8192, StorageGibibytes: 30}))(t)
	if updated.ManagedCap.StorageGibibytes != 60 || updated.ManagedCap.CPUMilliCores != 3900 {
		t.Fatal("stale storage total applied")
	}
	n.part.Accounts[0].Files = q.FileLimit
	n.report(t)
	c := testkit.Must(s.AccountStorageCapacity(ctx, tenant))(t)
	if c.State != "files_full" || c.FilesUsed == nil || *c.FilesUsed != c.FileLimit || !c.Default || c.CanJoin {
		t.Fatal("file count hidden or unsafe fallback")
	}
}

func TestAccountStorageGradualRollout(t *testing.T) {
	n, f := accountFixture(t)
	ctx, tenant := t.Context(), f.policy.Tenant
	n.policy(t, "observe", 256<<20)
	if _, q := f.accountRequest(t, 60); q.Executable {
		t.Fatal("shadow mode sold storage")
	}
	legacy := nodeTenant(t, n.s, "legacy", 50)
	// The legacy API supplies the default class before movable-RWO validation.
	ps := &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, DefaultedClass: true, StorageClassName: "legacy-rwo", Mounts: []model.AppPersistentStorageMount{{Kind: "directory", Path: "/data"}}}
	spec := model.AppSpec{RuntimeID: legacy.policy.Runtime, Image: "registry.example/test:1", Replicas: 1, PersistentStorage: ps}
	old := testkit.Must(legacy.s.CreateApp(legacy.policy.Tenant, legacy.project.ID, "legacy-member", "", spec))(t)
	if old.Spec.PersistentStorage.AccountStorage() || old.Spec.PersistentStorage.ClaimName != "" || old.Spec.PersistentStorage.StorageClassName != "legacy-rwo" {
		t.Fatal("shadow decision changed the contract")
	}
	if testkit.Must(n.s.HasAccountStorage(ctx, old.TenantID))(t) {
		t.Fatal("shadow path created a ledger")
	}
	n.policy(t, "explicit", 256<<20)
	f.purchase(t, 60)
	n.deliver(t, 0)
	c := testkit.Must(n.s.AccountStorageCapacity(ctx, tenant))(t)
	if c.Default || !c.CanJoin {
		t.Fatal("explicit account incorrectly selected as default")
	}
	member := testkit.Must(f.createMember("optin"))(t)
	bound := n.mountMember(t, member, "optin-pvc")
	n.policy(t, "default", 256<<20)
	c = testkit.Must(n.s.AccountStorageCapacity(ctx, tenant))(t)
	if !c.CanJoin || !c.Default {
		t.Fatal("default account unavailable")
	}
	n.policy(t, "disabled", 256<<20)
	if old := nodeActive(t, n.s, member); old.Project != bound.Project || old.PVC != bound.PVC || old.Backend != bound.Backend {
		t.Fatal("a policy change moved existing data")
	}
	if c = testkit.Must(n.s.AccountStorageCapacity(ctx, tenant))(t); c.Default || c.CanJoin || c.Used == nil {
		t.Fatal("disabling new membership disabled usage or left joining enabled")
	}
}
