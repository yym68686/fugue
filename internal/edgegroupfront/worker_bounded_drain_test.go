package edgegroupfront

import (
	"encoding/json"
	"fugue/internal/testkit"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func drainFixture(t *testing.T) (Config, WorkerDrainGrant, *Service) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "activation.json")
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	first := testkit.Must(ApplyActivationCAS(path, activationRequest(ActivationOperationInit, 0, "a", "a", "bundle-a", 0), start.Add(-time.Minute)))(t)
	req := activationRequest(ActivationOperationPromote, 1, "a", "b", "bundle-b", 0)
	// Fixtures for ordinary activation use one image digest; a drain needs
	// two distinct physical transports pinned to different images.
	req.WorkerImageDigest = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	next := testkit.Must(ApplyActivationCAS(path, req, start))(t)
	cfg := Config{ActiveSlotFile: path, EdgeGroupID: first.Current.GroupID, EdgeID: "fixture-node", WorkerDrainGrantPath: filepath.Join(filepath.Dir(path), "drain.json"), WorkerDrainFrontUID: "01234567-89ab-cdef-0123-456789abcdef", RequireActivationState: true, WorkerTransport: "fixture-pinned-transport", workerTargets: map[workerImagePin]SlotTargets{workerPin(first.Current): {HTTPSAddress: "127.0.0.1:18443"}, workerPin(next.Current): {HTTPSAddress: "127.0.0.1:28443"}}}
	g := WorkerDrainGrant{Schema: WorkerDrainSchema, FrontUID: cfg.WorkerDrainFrontUID, Node: cfg.EdgeID, Previous: first.Current, Serving: next.Current, Start: start, Deadline: start.Add(WorkerDrainLimit), HealthyAt: start}
	return cfg, g, NewService(cfg, log.New(io.Discard, "", 0))
}

func writeDrainFixture(t *testing.T, cfg Config, g WorkerDrainGrant) {
	t.Helper()
	b := testkit.Must(json.Marshal(g))(t)
	testkit.NoErr(t, os.WriteFile(cfg.WorkerDrainGrantPath, b, 0600))
}

func addDrainFixture(t *testing.T, s *Service, worker ActivationState, withUpstream bool) (*workerDrainConnection, net.Conn, net.Conn) {
	t.Helper()
	d, client := net.Pipe()
	c := &workerDrainConnection{worker: workerPin(worker), generation: worker.Generation, downstream: d, cancel: func() {}}
	var backend net.Conn
	if withUpstream {
		c.upstream, backend = net.Pipe()
		t.Cleanup(func() { _ = c.upstream.Close(); _ = backend.Close() })
	}
	t.Cleanup(func() { _ = d.Close(); _ = client.Close() })
	if s.workerDrainConnections == nil {
		s.workerDrainConnections = make(map[*workerDrainConnection]struct{})
	}
	s.workerDrainConnections[c] = struct{}{}
	return c, client, backend
}

func TestWorkerDrainClosesOnlyExactPreviousTransportAtDeadline(t *testing.T) {
	cfg, g, s := drainFixture(t)
	old, client, backend := addDrainFixture(t, s, g.Previous, true)
	pending, _, _ := addDrainFixture(t, s, g.Previous, false)
	promoted, _, _ := addDrainFixture(t, s, g.Serving, true)
	reused := g.Previous
	reused.WorkerImageDigest = g.Serving.WorkerImageDigest
	unrelated, _, _ := addDrainFixture(t, s, reused, true)
	writeDrainFixture(t, cfg, g)
	testkit.NoErr(t, s.reconcileWorkerDrain(cfg, g.Deadline.Add(-time.Second)))
	testkit.Require(t, !(old.stopping || pending.stopping || s.workerDrainObservation.Remaining != 2), "closed or missed an old connection before deadline")
	testkit.NoErr(t, s.reconcileWorkerDrain(cfg, g.Deadline))
	testkit.Require(t, !old.stopping, "stale health witness authorized a closure")
	g.HealthyAt = g.Deadline
	writeDrainFixture(t, cfg, g)
	testkit.NoErr(t, s.reconcileWorkerDrain(cfg, g.Deadline))
	testkit.Require(t, !(!old.stopping || !pending.stopping || promoted.stopping || unrelated.stopping), "incorrect deadline target")
	for _, endpoint := range []net.Conn{client, backend} {
		_ = endpoint.SetReadDeadline(time.Now().Add(time.Second))
		if _, err := endpoint.Read(make([]byte, 1)); err != io.EOF {
			t.Fatalf("endpoint not closed: %v", err)
		}
	}
	testkit.Require(t, !s.attachDrainUpstream(pending, nil), "in-flight old dial attached after closure")
	testkit.NoErr(t, s.reconcileWorkerDrain(cfg, g.Deadline.Add(time.Second)))
	testkit.Require(t, s.workerDrainObservation.Forced == 2, "counted a repeated command")
	s.forgetDrainConnection(old)
	s.forgetDrainConnection(pending)
	testkit.NoErr(t, s.reconcileWorkerDrain(cfg, g.Deadline.Add(time.Second)))
	testkit.NoErr(t, s.reconcileWorkerDrain(cfg, g.Deadline.Add(3*time.Second)))
	testkit.Require(t, s.workerDrainObservation.Outcome == "closed_at_deadline", "forced completion not attributed")
}

func TestWorkerDrainQuietCompletionAndRollbackFence(t *testing.T) {
	cfg, g, s := drainFixture(t)
	writeDrainFixture(t, cfg, g)
	testkit.NoErr(t, s.reconcileWorkerDrain(cfg, g.Start))
	testkit.NoErr(t, s.reconcileWorkerDrain(cfg, g.Start.Add(workerDrainQuiet-time.Nanosecond)))
	testkit.Require(t, s.workerDrainObservation.Outcome == "", "reported empty before quiet window")
	testkit.NoErr(t, s.reconcileWorkerDrain(cfg, g.Start.Add(workerDrainQuiet)))
	testkit.Require(t, s.workerDrainObservation.Outcome == "drained_naturally", "did not finish naturally")
	s = NewService(cfg, log.New(io.Discard, "", 0))
	old, _, _ := addDrainFixture(t, s, g.Previous, true)
	testkit.NoErr(t, testkit.Err(ApplyActivationCAS(cfg.ActiveSlotFile, activationRequest(ActivationOperationRollback, 2, "b", "a", "bundle-a", 2), g.Deadline.Add(-time.Second))))
	g.HealthyAt = g.Deadline
	writeDrainFixture(t, cfg, g)
	if err := s.reconcileWorkerDrain(cfg, g.Deadline); err == nil || old.stopping {
		t.Fatal("delayed deadline command crossed rollback")
	}
}

func TestNaturalDrainRequiresActualExitAndQuietWindow(t *testing.T) {
	cfg, g, s := drainFixture(t)
	cfg.WorkerDrainMode = WorkerDrainNatural
	testkit.NoErr(t, cfg.validateWorkerDrain())
	s.Config = cfg
	var out strings.Builder
	s.writeWorkerDrainMetrics(&out)
	if !strings.Contains(out.String(), "fugue_edge_front_worker_drain_natural 1\n") {
		t.Fatal("natural drain capability missing before handoff")
	}
	old, _, _ := addDrainFixture(t, s, g.Previous, true)
	pending, _, _ := addDrainFixture(t, s, g.Previous, false)
	addDrainFixture(t, s, g.Serving, true)
	now := g.Deadline.Add(24 * time.Hour)
	g.HealthyAt = now
	writeDrainFixture(t, cfg, g)
	testkit.NoErr(t, s.reconcileWorkerDrain(cfg, now))
	if old.stopping || pending.stopping || s.workerDrainObservation.Remaining != 2 || s.workerDrainObservation.Outcome != "" {
		t.Fatal("live or dialing connections lost at deadline")
	}
	s.forgetDrainConnection(old)
	testkit.NoErr(t, s.reconcileWorkerDrain(cfg, now.Add(workerDrainQuiet)))
	if s.workerDrainObservation.Remaining != 1 || s.workerDrainObservation.Outcome != "" {
		t.Fatal("pending dial was reported drained")
	}
	s.forgetDrainConnection(pending)
	testkit.NoErr(t, s.reconcileWorkerDrain(cfg, now.Add(2*workerDrainQuiet)))
	if s.workerDrainObservation.Outcome != "" {
		t.Fatal("no quiet interval")
	}
	testkit.NoErr(t, s.reconcileWorkerDrain(cfg, now.Add(3*workerDrainQuiet)))
	if o := s.workerDrainObservation; o.Outcome != "drained_naturally" || o.Forced != 0 || o.Remaining != 0 {
		t.Fatalf("unexpected drain result: %+v", o)
	}
}

func TestNaturalDrainRequiresPinnedProjection(t *testing.T) {
	t.Setenv("FUGUE_EDGE_FRONT_WORKER_DRAIN_MODE", "natural")
	cfg := ConfigFromEnv()
	if cfg.WorkerDrainMode != WorkerDrainNatural {
		t.Fatal("missing explicit mode")
	}
	cfg.WorkerDrainGrantPath = ""
	testkit.WantErr(t, cfg.validateWorkerDrain(), "untracked natural drain")
	cfg, _, _ = drainFixture(t)
	cfg.WorkerDrainMode = "invalid"
	testkit.WantErr(t, cfg.validateWorkerDrain(), "unknown mode must not enable force-close")
}

func TestFleetV1WireContract(t *testing.T) {
	raw, err := os.ReadFile("../releasequery/edge_v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var wire struct{ DrainSeconds, FrontDrainSeconds, WitnessSeconds int }
	if err := json.Unmarshal(raw, &wire); err != nil {
		t.Fatal(err)
	}
	if time.Duration(wire.DrainSeconds)*time.Second != WorkerDrainLimit ||
		time.Duration(wire.WitnessSeconds)*time.Second != workerDrainMaxWitnessAge ||
		wire.FrontDrainSeconds != 10*60 {
		t.Fatalf("runtime no longer implements the archived v1 contract %+v", wire)
	}
}
