package cli

import (
	"context"
	"testing"
	"time"

	sc "fugue/internal/storagecapacity"
)

// Use the same Kubernetes runner as ordinary local-volume retirement so that
// claim and PV deletion still require exact UID/resourceVersion preconditions.
func retainedFixture(t *testing.T) (*retirementFake, volumeRetirementOptions, *sc.TenantCapacity) {
	t.Helper()
	f := newRetirementFake(t)
	meta := physicalMap(f.pvc, "metadata")
	delete(meta, "labels")
	delete(meta, "annotations")
	uid := "00807000-0000-0000-0000-100000000008"
	name := "pvc-" + uid
	meta["uid"] = uid
	physicalMap(f.pvc, "spec")["storageClassName"] = sc.NodeElasticClass
	physicalMap(f.pvc, "spec")["volumeName"] = name
	s := physicalMap(f.pv, "spec")
	physicalMap(f.pv, "metadata")["name"] = name
	s["storageClassName"] = sc.NodeElasticClass
	physicalMap(s, "claimRef")["uid"] = uid
	physicalMap(s, "local")["path"] = sc.NodeRoot + "/" + name
	when := time.Now().Add(-time.Minute)
	size := int64(1 << 20)
	v := sc.Binding{AppID: "app_sample", ID: "vol_123_ab", Generation: 4, State: "retained", Claim: "archive-db-2", PVC: uid, PV: "volume-uid", Backend: "fs:20000:9007199254740993", Project: 20000, Limit: 1 << 30, RetainedAt: &when}
	d := &sc.TenantCapacity{Tenant: "tenant_sample", Bindings: []sc.NodeBinding{{Binding: v, Class: sc.NodeElasticClass, Pool: "pool", Domain: "domain", Epoch: "epoch", Revision: 2, Ack: 2, Target: &size, Confirmed: &size}}}
	o := volumeRetirementOptions{namespace: "test-system", storageRoot: sc.NodeRoot, capacityTenant: d.Tenant, readCapacity: func(string) (sc.TenantCapacity, error) { return *d, nil }}
	return f, o, d
}

func TestRetainedProjectRequiresMatchingGrantBeforePVCDeletion(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*sc.NodeBinding)
	}{
		{"active", func(v *sc.NodeBinding) { v.Binding.State = "active" }},
		{"grant pending", func(v *sc.NodeBinding) { v.Revision++ }},
		{"acknowledged grant changed", func(v *sc.NodeBinding) { v.Revision++; v.Ack++ }},
		{"new backend", func(v *sc.NodeBinding) { v.Binding.Backend += "1" }},
		{"new generation", func(v *sc.NodeBinding) { v.Binding.Generation++ }},
		{"new claim", func(v *sc.NodeBinding) { v.Binding.PVC = "other" }},
		{"new tenant domain", func(v *sc.NodeBinding) { v.Domain = "other" }},
		{"not an application", func(v *sc.NodeBinding) { v.Binding.AppID = "service_fixture" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, o, d := retainedFixture(t)
			p, err := planVolumeRetirement(t.Context(), f.kube, f.host, o, "archive-db-2")
			if err != nil || !p.CanExecute {
				t.Fatalf("expected an executable retained plan: %v %+v", err, p.Blockers)
			}
			tc.change(&d.Bindings[0])
			if _, err = executeVolumeRetirement(t.Context(), f.kube, f.host, o.readCapacity, p, "test"); err == nil || len(f.writes) != 0 || f.hostCalls != 0 {
				t.Fatal("changed generation admitted")
			}
		})
	}
}

func TestRetainedProjectCannotUseOrdinaryRetirement(t *testing.T) {
	f, o, _ := retainedFixture(t)
	o.capacityTenant = ""
	if _, err := planVolumeRetirement(t.Context(), f.kube, f.host, o, "archive-db-2"); err == nil {
		t.Fatal("unenrolled root cleanup")
	}
	if physical := (&retirementPlan{}).checkClass(physicalMap(f.pv, "spec")); physical == nil {
		t.Fatal("elastic class treated like ordinary PV")
	}
	if err := (retirementPlan{StorageRoot: sc.NodeRoot, Path: sc.NodeRoot + "/pvc-claim", Source: "orphan-directory"}).checkProjectScope(); err == nil {
		t.Fatal("root orphan accepted")
	}
	if len(f.writes) > 0 {
		t.Fatal("unexpected write")
	}
}

func TestRetainedProjectRequiresClearanceAndLaterSettlement(t *testing.T) {
	f, o, d := retainedFixture(t)
	v, err := planSelectedVolumeRetirement(t.Context(), f.kube, f.host, o, []string{"archive-db-2"})
	if err != nil || !v.CanExecute {
		t.Fatalf("plan: %v %v", err, v.Blockers)
	}
	p := v.Plan
	if p.Project == nil || p.Project.Project != 20000 {
		t.Fatal("missing quota identity")
	}
	if _, err = executeVolumeRetirement(t.Context(), f.kube, f.host, o.readCapacity, v, "test"); err == nil || len(f.pv) == 0 || len(f.pvc) != 0 {
		t.Fatal("a plain unlink receipt released an elastic PV")
	}
	if _, err = readProjectCompletion(t.Context(), f.kube, v); err == nil {
		t.Fatal("premature settlement")
	}
	host := func(ctx context.Context, r map[string]any) (map[string]any, error) {
		out, err := f.host(ctx, r)
		if err == nil && r["mode"] == "retire" {
			out["quota_cleared"] = true
			out["backend_id"] = p.Project.Backend
			out["path"] = p.Path
		}
		return out, err
	}
	d.Bindings[0].Used = nil
	if _, err = executeVolumeRetirement(t.Context(), f.kube, host, o.readCapacity, v, "test"); err != nil || len(f.pv) != 0 {
		t.Fatalf("resume: %v", err)
	}
	req, err := readProjectCompletion(t.Context(), f.kube, v)
	if err != nil {
		t.Fatal(err)
	}
	conf := physicalMap(req, "confirmation")
	if conf["volume_id"] != p.Project.Volume || conf["pvc_uid"] != p.PVCUID || conf["backend_id"] != p.Project.Backend || req["tenant_id"] != p.Project.Tenant {
		t.Fatal("changed settlement identity")
	}
	repeated, err := readProjectCompletion(t.Context(), f.kube, v)
	if err != nil || sc.Digest(req) != sc.Digest(repeated) {
		t.Fatal("non-idempotent settlement evidence")
	}
	f.pvc = map[string]any{"metadata": map[string]any{"uid": "reused"}}
	if _, err = readProjectCompletion(t.Context(), f.kube, v); err == nil {
		t.Fatal("claim name reused")
	}
}
