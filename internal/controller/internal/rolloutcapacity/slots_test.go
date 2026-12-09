package rolloutcapacity

import (
	"context"
	"errors"
	"testing"
	"time"

	"fugue/internal/runtime"
	"fugue/internal/testkit"
)

func TestManagedRolloutCapacityDomainKeyIgnoresMapAndTolerationOrder(t *testing.T) {
	t.Parallel()

	left := runtime.SchedulingConstraints{
		NodeSelector: map[string]string{"node": "ns101351", "pool": "shared"},
		Tolerations: []runtime.Toleration{
			{Key: "dedicated", Operator: "Equal", Value: "apps", Effect: "NoSchedule"},
			{Key: "maintenance", Operator: "Exists", Effect: "NoExecute"},
		},
	}
	right := runtime.SchedulingConstraints{
		NodeSelector: map[string]string{"pool": "shared", "node": "ns101351"},
		Tolerations: []runtime.Toleration{
			{Key: "maintenance", Operator: "Exists", Effect: "NoExecute"},
			{Key: "dedicated", Operator: "Equal", Value: "apps", Effect: "NoSchedule"},
		},
	}
	if got, want := domainKey(left), domainKey(right); got != want {
		t.Fatalf("equivalent scheduling constraints produced different capacity domains: %q != %q", got, want)
	}
}

func TestManagedRolloutCapacityDomainLockSerializesSameDomain(t *testing.T) {
	t.Parallel()

	var slots Slots
	scheduling := runtime.SchedulingConstraints{NodeSelector: map[string]string{"kubernetes.io/hostname": "ns101351"}}
	unlockFirst, err := slots.Acquire(t.Context(), scheduling, "first", nil)
	testkit.NoErr(t, err)
	type result struct {
		unlock func()
		err    error
	}
	acquired := make(chan result, 1)
	go func() {
		unlock, err := slots.Acquire(t.Context(), scheduling, "second", nil)
		acquired <- result{unlock: unlock, err: err}
	}()

	select {
	case second := <-acquired:
		if second.err == nil {
			second.unlock()
		}
		t.Fatalf("second rollout finished before release: %v", second.err)
	case <-time.After(25 * time.Millisecond):
	}
	unlockFirst()
	select {
	case second := <-acquired:
		if second.err != nil {
			t.Fatal(second.err)
		}
		second.unlock()
	case <-time.After(5 * time.Second):
		t.Fatal("second rollout did not continue after release")
	}
}

func TestManagedRolloutCapacityDomainLockCancellationDoesNotStealSlot(t *testing.T) {
	var slots Slots
	scheduling := runtime.SchedulingConstraints{}
	first, err := slots.Acquire(t.Context(), scheduling, "first", nil)
	testkit.NoErr(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if unlock, err := slots.Acquire(ctx, scheduling, "second", nil); unlock != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("canceled waiter acquired slot: %v", err)
	}
	first()
	first()
	if unlock, err := slots.Acquire(context.Background(), scheduling, "third", nil); err != nil {
		t.Fatal(err)
	} else {
		unlock()
	}
}
