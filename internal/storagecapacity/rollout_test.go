package storagecapacity

import (
	"encoding/json"
	"strconv"
	"testing"
)

func TestStoragePilotFailsClosedOnRollback(t *testing.T) {
	p := Disabled("managed")
	p.Stage, p.Contract, p.DefaultMode = "default", AccountContract, AccountContract
	p.Include = PilotTenants{"allowed", "paused"}
	p.Exclude = []string{"paused"}
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	var read RuntimePolicy
	if err := json.Unmarshal(raw, &read); err != nil {
		t.Fatal(err)
	}
	review := read.Cohort()
	for _, tenant := range []string{"allowed", "paused", "other", "new", ""} {
		want := tenant == "allowed"
		if review(tenant) != want || read.AccountsEnabled(tenant) != want || read.Select(tenant, false) != want {
			t.Fatalf("pilot decision disagreed for %q", tenant)
		}
	}
	// The old reader ignores included_tenants, so its only positive
	// selector is rollout_percent.
	read.Include = nil
	if read.Eligible("allowed") || read.Eligible("other") || read.Percent != 0 {
		t.Fatal("previous reader could widen a pilot")
	}
	p.Freeze = true
	if p.AccountsEnabled("allowed") {
		t.Fatal("pilot ignored freeze")
	}
	p.Include = PilotTenants{}
	if raw, err := json.Marshal(p); err != nil || json.Unmarshal(raw, &read) != nil || read.Include == nil || read.Eligible("allowed") {
		t.Fatal("empty pilot did not round trip as an empty set")
	}
	p.Percent = 100
	if p.Validate() == nil || p.Eligible("allowed") {
		t.Fatal("percentage and explicit membership were combined")
	}
	if err := json.Unmarshal([]byte(`{"included_tenants":null,"rollout_percent":100}`), &read); err == nil {
		t.Fatal("null list was interpreted as percentage rollout")
	}
	p.Percent = 0
	for _, invalid := range []PilotTenants{{"a", "a"}, {""}, {"bad id"}} {
		p.Include = invalid
		if p.Validate() == nil {
			t.Fatal("accepted bad pilot list")
		}
	}
}

func TestStorageReviewMatchesSingleTenant(t *testing.T) {
	p := Disabled("managed")
	p.Stage, p.Contract = "explicit", "shared_ceiling"
	p.Exclude = []string{"id1", "id7"}
	for _, percent := range []int64{0, 1, 53, 100} {
		p.Percent = percent
		review := p.Cohort()
		for i := range 10000 {
			id := "id" + strconv.Itoa(i)
			if review(id) != p.Select(id, true) || p.Select(id, false) {
				t.Fatalf("mismatch for %s at %d", id, percent)
			}
		}
	}
}

func BenchmarkStoragePilotReview(b *testing.B) {
	p := Disabled("managed")
	p.Stage, p.Contract = "explicit", "shared_ceiling"
	ids := make([]string, 10000)
	for i := range ids {
		ids[i] = "id" + strconv.Itoa(i)
		if i%2 == 0 {
			p.Include = append(p.Include, ids[i])
		}
		if i%5 == 0 {
			p.Exclude = append(p.Exclude, ids[i])
		}
	}
	for _, indexed := range []bool{false, true} {
		b.Run(map[bool]string{false: "individual", true: "indexed"}[indexed], func(b *testing.B) {
			for b.Loop() {
				eligible := p.Eligible
				if indexed {
					eligible = p.Cohort()
				}
				count := 0
				for _, id := range ids {
					if eligible(id) {
						count++
					}
				}
				if count != 4000 {
					b.Fatal(count)
				}
			}
		})
	}
}

func TestPolicyExpansionCoversUnseenIDsAndPlatformGates(t *testing.T) {
	old := Disabled("managed")
	old.Stage, old.Contract, old.Percent = "default", "shared_ceiling", 100
	old.Exclude = []string{"future"}
	old.Capabilities = []string{"required"}
	next := old
	next.Exclude = nil
	if !next.Expands(old) || old.Expands(next) {
		t.Fatal("lifting an exclusion must require an approved pool")
	}
	next = old
	next.Capabilities = nil
	if !next.Expands(old) || old.Expands(next) {
		t.Fatal("lifting a capability requirement must require an approved pool")
	}
	next = old
	next.Percent, next.Include = 0, PilotTenants{"only"}
	if next.Expands(old) || !old.Expands(next) {
		t.Fatal("narrowing to one eligible workspace should remain possible")
	}
	old = next
	next.Include = PilotTenants{"new"}
	if !next.Expands(old) {
		t.Fatal("replacing a pilot with an unseen workspace was missed")
	}
	next.Freeze = true
	if next.Expands(old) || !old.Expands(next) {
		t.Fatal("freeze should be possible without a ready device, resuming should not")
	}
}
