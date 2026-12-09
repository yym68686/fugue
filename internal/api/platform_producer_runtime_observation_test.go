package api

import (
	"context"
	"errors"
	"log"
	"testing"
	"time"

	"fugue/internal/api/internal/producerobservation"
	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/platformproducer"
	"fugue/internal/testkit"
)

func producerRuntimeSnapshot(t *testing.T, s *Server) producerobservation.Observation {
	t.Helper()
	value, err := s.ProducerRuntimeObservation(t.Context())
	mustNoErr(t, err)
	out := value.(producerobservation.Observation)
	testkit.Require(t, !(out.SchemaVersion != producerobservation.Schema || out.BootID == "" || out.PID <= 0 || out.StartedAt.IsZero() || out.FleetCoverageProven), "invalid process identity or self-certified fleet coverage", out)
	for _, calls := range []producerobservation.Calls{out.Managers, out.Workers, out.NewInput} {
		testkit.Require(t, calls.Started == calls.Active+calls.Returned, "inconsistent function lifetime counters", calls)
	}
	return out
}

func TestProducerRuntimeRealCaptureCancellationAndPanic(t *testing.T) {
	state, server, _, _, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	activateTestProducer(t, server, "runtime-observation", "shadow")
	initial := producerRuntimeSnapshot(t, server)
	testkit.Require(t, initial.InputDeferralProtocol == platformproducer.InputDeferralSchema, "finite control capability not identified", initial)
	testkit.Require(t, !(initial.AdmissionInstalled || initial.Participant != nil || initial.ProducerStarted), "observation installed a production gate", initial)
	entered, release := make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := server.reconcilePlatformConfigurationWithCapture(ctx, func(captureCtx context.Context, _ model.Principal) (platformIntentProjectionResponse, error) {
			close(entered)
			<-release // intentionally remain alive after the caller cancels
			return platformIntentProjectionResponse{}, captureCtx.Err()
		})
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("real producer did not enter capture")
	}
	cancel()
	active := producerRuntimeSnapshot(t, server)
	if active.NewInput.Active != 1 || active.NewInput.Returned != 0 || !active.ProducerStarted || active.AdmissionInstalled {
		close(release)
		t.Fatal("canceled real capture was declared returned", active)
	}
	close(release)
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal("capture cancellation changed", err)
	}
	func() {
		defer func() {
			testkit.Check(t, recover() == "synthetic-capture-panic", "producer panic was changed or swallowed")
		}()
		_, _ = server.reconcilePlatformConfigurationWithCapture(t.Context(), func(context.Context, model.Principal) (platformIntentProjectionResponse, error) {
			panic("synthetic-capture-panic")
		})
	}()
	returned := producerRuntimeSnapshot(t, server)
	testkit.Require(t, !(returned.NewInput != (producerobservation.Calls{Started: 2, Returned: 2}) || !returned.TrackingComplete), "real capture error/panic lost its lifetime", returned)
	restarted := NewServer(state, auth.New(state, ""), nil, ServerConfig{})
	fresh := producerRuntimeSnapshot(t, restarted)
	testkit.Require(t, !(fresh.BootID == returned.BootID || fresh.NewInput.Started != 0), "new boot inherited another process's evidence", fresh)
}

func TestProducerRuntimeRealBackgroundJoinsWorkers(t *testing.T) {
	_, server, _, _, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	started := make(chan struct{}, 1)
	server.log = log.New(producerLeadershipLog{started}, "", 0)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() {
		server.StartBackgroundPlatformConfiguration(ctx)
		close(done)
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("background worker did not start")
	}
	live := producerRuntimeSnapshot(t, server)
	testkit.Require(t, !(live.Managers.Active != 1 || live.Workers.Active != 1 || len(live.ActiveWorkers) != 1 || live.ActiveWorkers[0].Scope != platformproducer.Scope), "background lifetime was not wired", live)
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("background worker did not return")
	}
	exited := producerRuntimeSnapshot(t, server)
	testkit.Require(t, !(exited.Managers != (producerobservation.Calls{Started: 1, Returned: 1}) || exited.Workers != (producerobservation.Calls{Started: 1, Returned: 1}) || len(exited.ActiveWorkers) != 0 || !exited.TrackingComplete), "background return did not join its workers", exited)
}
