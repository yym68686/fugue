package storagecapacity

import (
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestReservationIsOptionalAndExact(t *testing.T) {
	var omitted, zero Spec
	if err := json.Unmarshal([]byte(`{"storage_size":"1Gi"}`), &omitted); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(`{"storage_size":"1Gi","storage_reservation":"0"}`), &zero); err != nil {
		t.Fatal(err)
	}
	if zero.Reservation != "0" || omitted.Reservation != "" || Digest(omitted) == Digest(zero) {
		t.Fatal("omission collapsed into a zero request")
	}
	for _, bad := range []string{`null`, `""`, `-1`, `0`, `"-1Gi"`, `"1.5"`, `"0.000000000001"`, `"1e10000"`, `"1.0e-99"`, `"100Ei"`, `"10 Gi"`, `"9223372036854775808"`, `"1.0000000001"`} {
		var req Request
		if err := json.Unmarshal([]byte(`{"storage_reservation":`+bad+"}"), &req); err == nil {
			t.Errorf("accepted %s: %+v", bad, req)
		}
	}
	for raw, n := range map[string]int64{"0": 0, "1Gi": 1 << 30, "1024Mi": 1 << 30, "1.5Gi": 1536 << 20, "1e6": 1000000, "10G": 10000000000} {
		got, err := Bytes(raw)
		if err != nil || got != n {
			t.Errorf("%s: %d (%v)", raw, got, err)
		}
	}
	for _, s := range []Spec{{"1Gi", "2Gi"}, {"100", "0"}, {"1Gi", "1Mi"}, {"0", "0"}} {
		if _, err := Parse(s); err == nil {
			t.Errorf("accepted %+v", s)
		}
	}
	if _, err := Resolve(Spec{"1Gi", "1Gi"}, Request{Size: "2Gi"}); err == nil {
		t.Fatal("implicitly raised a fixed guarantee")
	}
	if _, err := Resolve(zero, Request{Size: "512Mi"}); err == nil {
		t.Fatal("accepted a shrink")
	}
	if _, err := Aligned(1<<63-2, 4096); err == nil {
		t.Fatal("overflow")
	}
}

func TestCommitmentAndHeadroom(t *testing.T) {
	for u := int64(0); u < 100; u++ {
		for r := int64(0); r < 100; r++ {
			c, h := Commitment(u, r)
			if c < u || c < r || h < 0 || c != u+h || h > 0 && c != r {
				t.Fatalf("u=%d r=%d c=%d h=%d", u, r, c, h)
			}
		}
	}
}

func TestCapacityPlansUseFreshIdentitiesAndReviewPeak(t *testing.T) {
	const gb = int64(1 << 30)
	now := time.Now().UTC()
	used, files := 5*gb, int64(11)
	p := Pool{Policy: Policy{Tenant: "t", NodeUID: "uid", Runtime: "r", FS: "fs", VG: "vg", Inodes: 100, Elastic: 60 * gb, Logical: 200 * gb, MaxVolumes: 4, Enabled: true, AllowReplacement: true, Revision: 1},
		Evidence: &Observation{NodeUID: "uid", FS: "fs", VG: "vg", At: now, Device: 60 * gb, FSTotal: 59 * gb, Free: 35 * gb, FreeInodes: 800, TotalInodes: 1000, VGTotal: 200 * gb, VGFree: 60 * gb, Extent: 4 << 20, Quota: true, Thick: true, Complete: true,
			Volumes: []Volume{{PVC: "a", Backend: "dir", Project: 1, InodeLimit: 100, InodesUsed: &files, Limit: 20 * gb, Kind: Project, Used: &used}}},
		Bindings: []Binding{{ID: "vol", State: "active", Generation: 1, AppID: "app", PVC: "a", PV: "pa", Backend: "dir", Project: 1, Limit: 20 * gb}}}
	i := Intent{App: "app", Runtime: "r", Hash: "hash", Mode: "movable_rwo", Class: ElasticClass, Stopped: true, BudgetFree: 20 * gb, Desired: Spec{"20Gi", "0"}}
	preview := func(r Quantity) View {
		v, err := Preview(i, p, Request{Reservation: r}, now)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	view := preview("20Gi")
	if !view.Plan.Executable || !view.Plan.Downtime || !view.Plan.Copy || view.Plan.Parent != 20*gb || view.Plan.Tenant != 20*gb || view.Effective.Shared == nil || *view.Effective.Shared != 35*gb {
		t.Fatalf("bad upgrade: %+v", view.Plan)
	}
	req := Request{Reservation: "20Gi", Revision: &view.Revision, Digest: view.Plan.Digest}
	if view.Confirm(req) == nil {
		t.Fatal("missing confirmation")
	}
	req.AllowDowntime = true
	req.AllowReplacement = true
	p.Evidence.Free -= gb
	if err := preview("20480Mi").Confirm(req); err != nil {
		t.Fatalf("equivalent plan: %v", err)
	}
	p.Policy.Revision++
	if preview("20Gi").Confirm(req) == nil {
		t.Fatal("stale policy confirmed")
	}
	for _, caseInfo := range []struct {
		edit func()
		code string
	}{
		{func() { i.Stopped = false }, "storage_stop_required"},
		{func() { i.Stopped = true; i.BudgetFree = gb }, "storage_budget_exceeded"},
		{func() { i.BudgetFree = 20 * gb; p.Holds = 30 * gb }, "storage_pool_insufficient"},
		{func() { p.Holds = 0; p.Evidence.Volumes[0].Backend = "moved" }, "storage_evidence_stale"},
		{func() { p.Evidence.Volumes[0].Backend = "dir"; p.Evidence.At = now.Add(-FreshFor - time.Second) }, "storage_evidence_stale"},
	} {
		caseInfo.edit()
		v := preview("20Gi")
		if v.Plan.Executable || len(v.Plan.Blockers) != 1 || v.Plan.Blockers[0].Code != caseInfo.code {
			t.Fatalf("wanted %s: %+v", caseInfo.code, v.Plan)
		}
	}
	stale := preview("20Gi")
	if stale.Effective.Reserved != nil || stale.Effective.Used != nil {
		t.Fatal("displayed stale usage or reservation as verified")
	}
	legacy := Intent{App: "old", Desired: Spec{Size: "20Gi"}}
	old, err := Preview(legacy, Pool{}, Request{Reservation: "0"}, now)
	if err != nil || old.Effective.State != "legacy_unverified" || old.Effective.Reserved != nil || old.Plan.Executable {
		t.Fatalf("legacy acquired unearned capacity: %+v, %v", old, err)
	}
	var blocker *Blocker
	if _, err := Parse(Spec{"20Gi", "10Gi"}); !errors.As(err, &blocker) || blocker.Code != "storage_reservation_unsupported" {
		t.Fatal("partial reservation not clearly rejected")
	}
}
