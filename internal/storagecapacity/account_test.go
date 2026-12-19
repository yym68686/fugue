package storagecapacity

import (
	"strconv"
	"testing"
)

func accountReport(accounts, members int) (InventoryPart, NodePool) {
	p := NodePool{Limits: PoolLimits{Inodes: 50000}}
	all := InventoryPart{Schema: 3}
	for i := 0; i < accounts; i++ {
		all.Accounts = append(all.Accounts, AccountObservation{ID: "quota-" + strconv.Itoa(i), Project: int64(i + 1), Revision: 1, Limit: 60 << 30, Used: 12 << 30, Inodes: 50000, Files: 20001})
	}
	for i := 0; i < members; i++ {
		a := all.Accounts[i%accounts]
		suffix := strconv.Itoa(i)
		all.Members = append(all.Members, AccountMember{Quota: a.ID, Project: a.Project, Generation: 1, PVC: "pvc-" + suffix, Backend: "dir-" + suffix, Volume: "vol-" + suffix})
	}
	return all, p
}
func TestAccountInventoryIdentities(t *testing.T) {
	all, p := accountReport(1, 10000)
	if err := validateAccountInventory(all, p); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*InventoryPart){
		func(r *InventoryPart) { r.Accounts[1].Project = r.Accounts[0].Project },
		func(r *InventoryPart) { r.Members[1].Quota = r.Members[0].Quota },
		func(r *InventoryPart) { r.Members[1].Backend = r.Members[0].Backend },
		func(r *InventoryPart) { r.Members[1].PVC = r.Members[0].PVC },
		func(r *InventoryPart) { r.Members[1].Volume = r.Members[0].Volume },
		func(r *InventoryPart) { r.Accounts[0].Used = r.Accounts[0].Limit + 1 },
		func(r *InventoryPart) { r.Accounts[0].Files = r.Accounts[0].Inodes + 1 },
		func(r *InventoryPart) { r.Revisions = map[string]int64{"pvc-1": 1} },
	} {
		r, p := accountReport(2, 4)
		change(&r)
		if validateAccountInventory(r, p) == nil {
			t.Fatal("accepted inconsistent inventory")
		}
	}
}
func BenchmarkAccountInventory(b *testing.B) {
	for _, n := range [][2]int{{1, 1}, {1, 10000}, {10000, 10000}} {
		b.Run(strconv.Itoa(n[0])+"-projects-"+strconv.Itoa(n[1])+"-members", func(b *testing.B) {
			r, p := accountReport(n[0], n[1])
			b.ReportAllocs()
			for b.Loop() {
				if err := validateAccountInventory(r, p); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
