package edgehost

import (
	"testing"
	"time"
)

func TestWithdrawalNeedsFreshIndependentRoleFacts(t *testing.T) {
	now := time.Now().UTC()
	zero, one := uint64(0), uint64(1)
	r := Release{Machine: "machine", Boot: "boot", Role: "edge", Predecessor: digest([]byte("pid"))}
	w := Withdrawal{Machine: r.Machine, Boot: r.Boot, Role: r.Role, Predecessor: r.Predecessor, Observed: now, SelectionGone: now.Add(-time.Minute),
		DNSExpires: now, AdvertisementExpires: now, Inventory: digest([]byte("inventory")), ExternalReport: digest([]byte("observations")), AlternateCoverage: digest([]byte("coverage")),
		CurrentConnections: &zero, Inflight: &zero, SSHConsumers: &zero, ClusterConsumers: &zero}
	r.Withdrawal = w.Digest()
	if err := w.check(r, now); err != nil {
		t.Fatal(err)
	}
	if w.check(r, now.Add(2*time.Minute)) == nil {
		t.Fatal("used a stale drain observation")
	}
	for name, alter := range map[string]func(*Withdrawal){
		"undrained": func(v *Withdrawal) { v.CurrentConnections = &one },
		"unknown":   func(v *Withdrawal) { v.Inflight = nil },
		"ssh":       func(v *Withdrawal) { v.SSHConsumers = &one },
		"dns":       func(v *Withdrawal) { v.DNSExpires = now.Add(time.Second) },
		"h3":        func(v *Withdrawal) { v.AdvertisementExpires = now.Add(time.Second) },
		"mixed":     func(v *Withdrawal) { v.ClusterConsumers = &one },
		"boot":      func(v *Withdrawal) { v.Boot = "other" },
	} {
		v := w
		alter(&v)
		r.Withdrawal = v.Digest()
		if v.check(r, now) == nil {
			t.Errorf("failed to reject %s", name)
		}
	}
	r.Role, w.Role = "dns", "dns"
	w.SSHConsumers = &one
	r.Withdrawal = w.Digest()
	if w.check(r, now) == nil {
		t.Fatal("no alternate authority")
	}
	w.AuthorityReport = digest([]byte("dual protocol"))
	r.Withdrawal = w.Digest()
	if err := w.check(r, now); err != nil {
		t.Fatal(err)
	}
}
