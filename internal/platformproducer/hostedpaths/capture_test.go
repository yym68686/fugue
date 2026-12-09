package hostedpaths

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/testkit"
)

func TestHostedCaptureGatePrioritizesGlobalWithoutOverlappingOrWaiting(t *testing.T) {
	var g CaptureGate
	host, leaveHost, ok := g.Enter(t.Context(), true)
	testkit.Require(t, ok, "first host rejected")
	if _, _, ok = g.Enter(t.Context(), true); ok || host.Err() != nil {
		t.Fatal("host job displaced another")
	}
	if _, _, ok = g.Enter(t.Context(), false); ok || host.Err() == nil {
		t.Fatal("ordinary must cancel, not overlap")
	}
	if _, _, ok = g.Enter(t.Context(), false); ok {
		t.Fatal("cancellation is not completion")
	}
	leaveHost()
	ordinary, leaveOrdinary, ok := g.Enter(t.Context(), false)
	testkit.Require(t, ok, "ordinary could not resume after actual return")
	if _, _, ok = g.Enter(t.Context(), true); ok || ordinary.Err() != nil {
		t.Fatal("host job preempted ordinary")
	}
	leaveOrdinary()
	_, finish, ok := g.Enter(t.Context(), true)
	testkit.Require(t, ok, "new pending observation could not start")
	finish()
}

func TestPendingHostQueueCoalescesRolloutWaitsAndJoinsOnLoss(t *testing.T) {
	entered, done := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	schedule, stop := queue(t.Context(), func(ctx context.Context, j Job) {
		testkit.Check(t, !(calls.Add(1) != 1 || j.Authority.ID != "selected"), "duplicate or wrong work")
		close(entered)
		<-ctx.Done()
		close(done)
	})
	a := model.PlatformArtifactRelease{ID: "selected"}
	schedule(platformproducer.Policy{}, a)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("worker did not start")
	}
	for i := 0; i < 100; i++ {
		schedule(platformproducer.Policy{}, a)
	}
	stop()
	select {
	case <-done:
	default:
		t.Fatal("capture survived the elected worker")
	}
	schedule(platformproducer.Policy{}, a)
	testkit.Require(t, calls.Load() == 1, "queued old global ticks after shutdown")
}

func TestPendingHostCaptureRequiresOrdinaryContinuousGlobalPolicy(t *testing.T) {
	p := platformproducer.Policy{Mode: "serving", InputSource: "business-static-intent", TargetScope: platformconfig.GlobalScopeKey, DNSPolicyArtifactID: "dns", Serving: &platformproducer.ServingPolicy{}}
	testkit.Require(t, !(!CaptureAllowed(platformproducer.Scope, p) || CaptureAllowed("foreign", p)), "wrong scheduler scope")
	for _, change := range []func(*platformproducer.Policy){
		func(p *platformproducer.Policy) { p.Serving = &platformproducer.ServingPolicy{SinglePublication: true} },
		func(p *platformproducer.Policy) { p.Mode = "paused" }, func(p *platformproducer.Policy) { p.Serving = nil },
		func(p *platformproducer.Policy) { p.TargetScope = "authority-cell:other" }, func(p *platformproducer.Policy) { p.PublicationRole = platformconfig.PublicationRoleCellDNS },
		func(p *platformproducer.Policy) { p.InputSource = platformproducer.DNSProducerInputSource }, func(p *platformproducer.Policy) { p.DNSPolicyArtifactID = "" },
	} {
		q := p
		change(&q)
		testkit.Requiref(t, !CaptureAllowed(platformproducer.Scope, q), "borrowed a non-host policy: %+v", q)
	}
}
