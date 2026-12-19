package storagecapacity

import (
	"math"
	"testing"
	"time"
)

func TestNodeStorageGrantConservation(t *testing.T) {
	p := Disabled("runtime")
	p.Window = 16 * BlockUnit
	p.Startup = 2 * BlockUnit
	p.Trigger = 4 * BlockUnit
	total := 0
	for _, limit := range []int64{1, 2, 8, 17, 60} {
		for confirmed := int64(0); confirmed <= limit; confirmed++ {
			for used := int64(0); used <= confirmed; used++ {
				for _, free := range []int64{0, 1, 4095, 4096, 12290, 64 * BlockUnit, math.MaxInt64} {
					for _, minimum := range []int64{0, 1, BlockUnit, 3 * BlockUnit} {
						total++
						c, u, l := confirmed*BlockUnit, used*BlockUnit, limit*BlockUnit
						g, err := p.Grant(l, u, c, free, minimum)
						floor, _ := Aligned(u+minimum, BlockUnit)
						if err != nil {
							if min(l, c+min(l, free)/BlockUnit*BlockUnit) >= max(BlockUnit, floor) {
								t.Fatalf("unexpected denial l=%d u=%d c=%d free=%d minimum=%d: %v", l, u, c, free, minimum, err)
							}
							continue
						}
						if g <= 0 || g%BlockUnit != 0 || g < c || g > l || g < u+minimum || g-c > free {
							t.Fatalf("invalid execution grant %d", g)
						}
					}
				}
			}
		}
	}
	t.Logf("checked %d aligned and unaligned budgets", total)
}
func TestNodeStoragePressureAndEligibility(t *testing.T) {
	p := Disabled("runtime")
	p.Stage = "default"
	p.Percent = 100
	p.Contract = "shared_ceiling"
	p.Exclude = []string{"legacy"}
	if p.Validate() != nil || p.Select("legacy", true) || !p.Select("new", false) {
		t.Fatal("incorrect product cohort")
	}
	p.Stage = "explicit"
	if p.Select("new", false) || !p.Select("new", true) {
		t.Fatal("explicit stage changed defaults")
	}
	o := &Observation{At: time.Now(), Quota: true, Complete: true, FSTotal: 100, Free: 10, TotalInodes: 100, FreeInodes: 70}
	level, recovering := Pressure(o, "normal", false)
	if level != "blocked" || recovering {
		t.Fatal(level)
	}
	o.Free = 19
	level, recovering = Pressure(o, level, recovering)
	if level != "blocked" || !recovering {
		t.Fatal("resumed on first good scan")
	}
	level, recovering = Pressure(o, level, recovering)
	if level != "warning" || recovering {
		t.Fatal("did not resume after two measurements")
	}
	o.FreeInodes = 2
	if state, _ := Pressure(o, level, false); state != "blocked" {
		t.Fatal("inode pressure ignored")
	}
}
