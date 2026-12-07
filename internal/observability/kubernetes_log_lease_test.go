package observability

import (
	"context"
	"errors"
	"os"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestLogLeaseRenewalIndependentOfTwoMinutePoll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		api := &checkpointLeaseAPI{}
		p := NewPipeline(Config{KubernetesLogPollInterval: 2 * time.Minute}, nil)
		// Set drain mode directly: this test exercises the scheduler and Lease,
		// with no disk or log backend needed.
		p.cfg.KubernetesLogSpoolDrainOnly = true
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		p.ctx = ctx
		c := &kubernetesLogCollector{pipeline: p, checkpoint: checkpointStore(t, api), deliveries: &logDeliveryTracker{}}
		c.checkpoint.preReadBudget = logLeaseHeartbeatTick + 2*logCheckpointAPIBudget
		done := make(chan struct{})
		go func() { defer close(done); c.run() }()
		synctest.Wait()
		initial, err := api.Get(ctx, "cursor", metav1.GetOptions{})
		if err != nil || p.sourceCheckpoint.State != "draining" {
			t.Fatal("drain did not acquire authority", err, p.sourceCheckpoint.State)
		}
		firstCycle := p.sourceCheckpoint.ObservedAt
		time.Sleep(95 * time.Second)
		synctest.Wait()
		live, err := api.Get(ctx, "cursor", metav1.GetOptions{})
		if err != nil || !reflect.DeepEqual(initial.Annotations, live.Annotations) ||
			!reflect.DeepEqual(initial.Spec.HolderIdentity, live.Spec.HolderIdentity) ||
			!live.Spec.RenewTime.Time.Equal(initial.Spec.RenewTime.Add(90*time.Second)) ||
			api.revision != 4 || !p.sourceCheckpoint.LastSavedAt.IsZero() || !p.sourceCheckpoint.ObservedAt.Equal(firstCycle) {
			t.Fatalf("heartbeat did not renew just ownership: writes=%d observation=%+v err=%v", api.revision, p.sourceCheckpoint, err)
		}
		if _, acquired, err := checkpointStore(t, api).acquire(ctx, time.Now()); err != nil || acquired {
			t.Fatal("standby took over between the incumbent's collection cycles", acquired, err)
		}
		stop()
		<-done
		live, err = api.Get(t.Context(), "cursor", metav1.GetOptions{})
		if err != nil || live.Spec.HolderIdentity == nil || *live.Spec.HolderIdentity != "" {
			t.Fatal("normal shutdown did not release the Lease", err)
		}
	})
}

func TestLogLeaseHeartbeatFencesOnUnprovableRenewalOrReplacement(t *testing.T) {
	for _, failure := range []string{"timeout", "throttled", "unavailable", "replacement"} {
		t.Run(failure, func(t *testing.T) {
			now := time.Now()
			api := &checkpointLeaseAPI{}
			dir := privateLogSpoolDir(t)
			p := NewPipeline(Config{KubernetesLogSpoolDirectory: dir, KubernetesLogSpoolMaxBytes: 4096}, nil)
			c := &kubernetesLogCollector{pipeline: p, checkpoint: checkpointStore(t, api), clock: func() time.Time { return now }}
			t.Cleanup(func() { _ = p.releaseLogSpool() })
			state, acquired, err := c.acquireLogCollection(t.Context())
			if err != nil || !acquired {
				t.Fatal(acquired, err)
			}
			journal := p.logSpool.Load()
			if err := journal.append([]byte(`[{"message":"retained"}]`)); err != nil {
				t.Fatal(err)
			}
			cycle, cancelCycle := context.WithCancel(t.Context())
			defer cancelCycle()
			watch, cancelWatch := context.WithCancel(t.Context())
			defer cancelWatch()
			c.cancelLogCycle, c.cancelLogWatch = cancelCycle, cancelWatch
			revision := api.revision
			started := now
			switch failure {
			case "timeout":
				api.err = context.DeadlineExceeded
			case "throttled":
				api.updateErr = apierrors.NewTooManyRequests("renew throttled", 1)
			case "unavailable":
				api.updateErr = apierrors.NewServiceUnavailable("renew unavailable")
			case "replacement":
				api.lease.UID = "replacement"
			}
			now = started.Add(30 * time.Second)
			c.maintainLogLease(t.Context())
			if failure != "replacement" {
				if p.logSpool.Load() != journal || cycle.Err() != nil || watch.Err() != nil || api.revision != revision {
					t.Fatal("a single retryable failure fenced a still-authorized collector")
				}
				now = started.Add(50 * time.Second)
				c.maintainLogLease(t.Context())
			}
			if cycle.Err() == nil || watch.Err() == nil || p.logSpool.Load() != nil || api.revision != revision || !c.leaseSuspended {
				t.Fatal("lost authority did not cancel work and yield the journal without a cursor write")
			}
			if _, _, err := journal.head(); !errors.Is(err, os.ErrClosed) {
				t.Fatal("a fenced journal can still be used", err)
			}
			api.err, api.updateErr = nil, nil
			if err := c.checkpoint.save(t.Context(), state, started.Add(61*time.Second), false); !errors.Is(err, errLogCheckpointOwnership) {
				t.Fatal("an expired writer committed", err)
			}
			now = started.Add(61 * time.Second)
			successor := checkpointStore(t, api)
			if _, acquired, err := successor.acquire(t.Context(), now); err != nil || !acquired {
				t.Fatal("successor could not acquire authority", acquired, err)
			}
			if err := p.acquireLogSpool(); err != nil {
				t.Fatal("successor could not open retained journal", err)
			}
			_, payload, err := p.logSpool.Load().head()
			if err != nil || string(payload) != `[{"message":"retained"}]` {
				t.Fatal("successor lost pending work", err)
			}
		})
	}
}
