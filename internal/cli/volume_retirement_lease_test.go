package cli

import (
	"encoding/json"
	"testing"
	"testing/synctest"
	"time"

	coordination "k8s.io/api/coordination/v1"
)

func TestRetirementLeaseUsesKubernetesMicroTime(t *testing.T) {
	// Exercise both initial create and subsequent replace. RFC3339Nano drops
	// trailing zeroes and can also emit nanoseconds. Neither works for a Lease.
	synctest.Test(t, func(t *testing.T) {
		f := newRetirementFake(t)
		for _, delay := range []time.Duration{0, 123450 * time.Microsecond, 5 * time.Nanosecond, time.Second} {
			time.Sleep(delay)
			before := time.Now().Truncate(time.Microsecond)
			release, err := retirementLease(t.Context(), f.kube, "retire-fixture")
			if err != nil {
				t.Fatal(err)
			}
			data, err := json.Marshal(f.lease)
			if err != nil {
				t.Fatal(err)
			}
			var lease coordination.Lease
			if err = json.Unmarshal(data, &lease); err != nil {
				t.Fatalf("invalid Lease wire format: %v", err)
			}
			spec := lease.Spec
			if spec.RenewTime == nil || !spec.RenewTime.Time.Equal(before) || spec.LeaseDurationSeconds == nil || *spec.LeaseDurationSeconds != 1800 {
				t.Fatal("lease renewal time or duration changed")
			}
			if _, err = retirementLease(t.Context(), f.kube, "retire-fixture"); err == nil {
				t.Fatal("active lease acquired twice")
			}
			release()
			if physicalString(physicalMap(f.lease, "spec"), "holderIdentity") != "" {
				t.Fatal("lease still held")
			}
		}
	})
}
