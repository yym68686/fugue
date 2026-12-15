package edgegroupfront

import (
	"bytes"
	"encoding/json"
	"fugue/internal/testkit"
	"os"
	"strings"
	"testing"
	"time"
)

func TestIsolatedOverlapSharesActivationWithoutOwningFixedHistory(t *testing.T) {
	fixed, first := fixedRotationFixture(t)
	for i, op := range []string{"prepare", "commit"} {
		testkit.NoErr(t, testkit.Err(testNodeWorkerWrite(t, fixed, first, op, first.CreatedAt.Add(time.Duration(i)*time.Second))))
	}
	active := selectedRotation(t, fixed, "a")
	original := testkit.Must(os.ReadFile(fixed.fixedWorkerBindingsPath()))(t)
	overlap := fixed
	var d workerTransportDeclaration
	testkit.NoErr(t, json.Unmarshal([]byte(fixed.WorkerTransport), &d))
	d.Schema, d.HTTP, d.HTTPS = isolatedWorkerOverlapSchema, 38080, 38443
	d.Retained[0] = workerPin(active)
	raw := testkit.Must(json.Marshal(d))(t)
	overlap.WorkerTransport = string(raw)
	selectedRotation(t, overlap, "a")
	next := first
	next.Recipient.PodUID = "00000000-0000-4000-8000-000000000009"
	next.Expected, next.CreatedAt = active, active.UpdatedAt.Add(time.Second)
	next.PredecessorProcess, next.PredecessorWorkerUID = first.CandidateProcess, first.CandidateWorkerUID
	next.CandidateProcess, next.CandidateWorkerUID = NodeWorkerProcessDigest("overlap-edge", "overlap-caddy"), "00000000-0000-4000-8000-000000000010"
	next.Candidate = ActivationRepairRelease{"b", "overlap.p2", strings.Repeat("e", 40), "sha256:" + strings.Repeat("e", 64)}
	next.FixedRotation, next.FixedTransport = false, false
	next = testkit.Must(next.Seal())(t)
	for i, op := range []string{"prepare", "commit"} {
		if _, err := testNodeWorkerWrite(t, overlap, next, op, next.CreatedAt.Add(time.Duration(i)*time.Second)); err != nil {
			t.Fatalf("%s: %v", op, err)
		}
	}
	testkit.NoErr(t, overlap.prepareWorkerTransport())
	// Recreate the service to model a cold process reading the committed binding.
	_, got, targets, ok := NewService(overlap, nil).selectedWorker(overlap)
	testkit.Requiref(t, !(!ok || got == nil || next.Progress(*got) != NodeWorkerActivated || targets.HTTPSAddress != "127.0.0.1:38443"), "cold Front did not select the committed overlap listener: %+v, %+v", got, targets)
	overlapPath := overlap.workerBindingsPath()
	testkit.Require(t, overlapPath != fixed.fixedWorkerBindingsPath(), "fixed and overlap protocols share a binding path")
	testkit.NoErr(t, os.Rename(overlapPath, overlapPath+".unavailable"))
	if _, _, _, ok := NewService(overlap, nil).selectedWorker(overlap); ok {
		t.Fatal("lost overlap binding fell back to a retained slot")
	}
	testkit.NoErr(t, os.Rename(overlapPath+".unavailable", overlapPath))
	testkit.NoErr(t, testkit.Err(testNodeWorkerWrite(t, overlap, next, "rollback", next.CreatedAt.Add(2*time.Second))))
	if got := selectedRotation(t, overlap, "a"); next.Progress(got) != NodeWorkerReverted {
		t.Fatalf("rollback lost the pinned predecessor: %+v", got)
	}
	if after, err := os.ReadFile(fixed.fixedWorkerBindingsPath()); err != nil || !bytes.Equal(after, original) {
		t.Fatalf("overlap mutated fixed history: %v", err)
	}
}

func fixedRotationFixture(t *testing.T) (Config, NodeWorkerJournal) {
	t.Helper()
	cfg, j := nodeWorkerFixture(t, "b", 916)
	var d workerTransportDeclaration
	testkit.NoErr(t, json.Unmarshal([]byte(cfg.WorkerTransport), &d))
	d.Schema, d.Candidate, d.HTTP, d.HTTPS = fixedWorkerRotationSchema, workerImagePin{}, 0, 0
	raw := testkit.Must(json.Marshal(d))(t)
	cfg.WorkerTransport = string(raw)
	j.FixedTransport, j.FixedRotation = true, true
	j.ProbeServiceUID = "00000000-0000-4000-8000-000000000006"
	j = testkit.Must(j.Seal())(t)
	return cfg, j
}

func selectedRotation(t *testing.T, cfg Config, want string) ActivationState {
	t.Helper()
	testkit.NoErr(t, cfg.prepareWorkerTransport())
	slot, activation, targets, ok := NewService(cfg, nil).selectedWorker(cfg)
	testkit.Requiref(t, !(slot != want || !ok || activation == nil || targets != cfg.Slots[want]), "selected %q %+v %t, want %q", slot, targets, ok, want)
	return *activation
}

func TestFixedRotationPersistsAcrossInterruptedSwitchAndRollback(t *testing.T) {
	cfg, first := fixedRotationFixture(t)
	selectedRotation(t, cfg, "b")
	if got, err := ObserveFixedWorkerRotation(cfg, first.Recipient); err != nil || got != first.Expected {
		t.Fatalf("preflight failed to observe the exact B activation: %+v %v", got, err)
	}
	legacy := cfg
	legacy.WorkerTransport = strings.Replace(legacy.WorkerTransport, fixedWorkerRotationSchema, "fugue.worker-transport-fixed/v1", 1)
	testkit.WantErr(t, testkit.Err(testNodeWorkerWrite(t, legacy, first, "prepare", first.CreatedAt)), "legacy Front accepted a rotation journal")
	testkit.NoErr(t, testkit.Err(testNodeWorkerWrite(t, cfg, first, "prepare", first.CreatedAt)))
	testkit.ErrIs(t, testkit.Err(os.Stat(cfg.fixedWorkerBindingsPath())), os.ErrNotExist, "prepare updated listener bindings")
	// Commit's first rename succeeds; inject loss before the activation CAS.
	wire, err := json.Marshal(first)
	testkit.NoErr(t, err)
	now := first.CreatedAt.Add(time.Second)
	deadline := now.Add(10 * time.Second)
	checks := 0
	_, err = executeNodeWorkerWrite(cfg, first.Recipient, wire,
		NodeWorkerWrite{NodeWorkerWriteSchema, first.Recipient, first.Digest, "commit", deadline},
		func() time.Time {
			checks++
			if checks >= 4 {
				return deadline
			}
			return now
		})
	testkit.Require(t, err != nil, "interrupted commit succeeded")
	testkit.NoErr(t, testkit.Err(os.Stat(cfg.fixedWorkerBindingsPath())), "injected interruption did not reach the first rename")
	selectedRotation(t, cfg, "b")
	testkit.NoErr(t, testkit.Err(testNodeWorkerWrite(t, cfg, first, "commit", now.Add(time.Second))))
	active := selectedRotation(t, cfg, "a")
	testkit.Require(t, !(first.Progress(active) != NodeWorkerActivated || active.WorkerImageDigest != first.Candidate.WorkerImageDigest), "new A was not selected after the durable CAS")
	second := first
	second.Expected, second.CreatedAt = active, active.UpdatedAt.Add(time.Second)
	second.PredecessorProcess, second.PredecessorWorkerUID = first.CandidateProcess, first.CandidateWorkerUID
	second.CandidateProcess, second.CandidateWorkerUID = NodeWorkerProcessDigest("second-edge", "second-caddy"), "00000000-0000-4000-8000-000000000008"
	second.Candidate = ActivationRepairRelease{"b", "next-b.p1", strings.Repeat("e", 40), "sha256:" + strings.Repeat("e", 64)}
	second = testkit.Must(second.Seal())(t)
	for i, op := range []string{"prepare", "commit", "rollback"} {
		if _, err := testNodeWorkerWrite(t, cfg, second, op, second.CreatedAt.Add(time.Duration(i)*time.Second)); err != nil {
			t.Fatalf("second rotation %s: %v", op, err)
		}
		want := []string{"a", "b", "a"}[i]
		if live := selectedRotation(t, cfg, want); second.Progress(live) != []NodeWorkerProgress{NodeWorkerPending, NodeWorkerActivated, NodeWorkerReverted}[i] {
			t.Fatalf("second rotation %s selected the wrong release: %+v", op, live)
		}
	}
	testkit.NoErr(t, os.Remove(cfg.fixedWorkerBindingsPath()))
	testkit.NoErr(t, cfg.prepareWorkerTransport())
	if _, _, _, ok := NewService(cfg, nil).selectedWorker(cfg); ok {
		t.Fatal("fell back to a stale port after loss of the rotation binding")
	}
	testkit.WantErr(t, testkit.Err(ObserveFixedWorkerRotation(cfg, first.Recipient)), "preflight accepted a serving activation without its durable binding")
}

func TestFixedRotationDrainOnlyRetainsAndClosesExactPreviousRelease(t *testing.T) {
	cfg, j := fixedRotationFixture(t)
	cfg.WorkerDrainGrantPath, cfg.WorkerDrainFrontUID = cfg.ActiveSlotFile+".grant", j.Recipient.PodUID
	for i, op := range []string{"prepare", "commit"} {
		testkit.NoErr(t, testkit.Err(testNodeWorkerWrite(t, cfg, j, op, j.CreatedAt.Add(time.Duration(i)*time.Second))))
	}
	active := selectedRotation(t, cfg, "a")
	testkit.NoErr(t, cfg.prepareWorkerTransport())
	s := NewService(cfg, nil)
	old, _, _ := addDrainFixture(t, s, j.Expected, true)
	fresh, _, _ := addDrainFixture(t, s, active, true)
	start := active.UpdatedAt
	g := WorkerDrainGrant{Schema: WorkerDrainSchema, FrontUID: cfg.WorkerDrainFrontUID, Node: cfg.EdgeID, Previous: j.Expected, Serving: active, Start: start, Deadline: start.Add(WorkerDrainLimit), HealthyAt: start}
	writeDrainFixture(t, cfg, g)
	if err := s.reconcileWorkerDrain(cfg, g.Deadline.Add(-time.Second)); err != nil || old.stopping || fresh.stopping {
		t.Fatalf("connection lost before the deadline: %v", err)
	}
	g.HealthyAt = g.Deadline
	wrong := g
	wrong.Previous.BundleGeneration = "different-publication"
	writeDrainFixture(t, cfg, wrong)
	if err := s.reconcileWorkerDrain(cfg, g.Deadline); err == nil || old.stopping {
		t.Fatalf("unrelated grant was allowed to close the old Worker: %v", err)
	}
	writeDrainFixture(t, cfg, g)
	if err := s.reconcileWorkerDrain(cfg, g.Deadline); err != nil || !old.stopping || fresh.stopping {
		t.Fatalf("did not close only the old Worker at deadline: %v", err)
	}
}

// A return from an overlap port must not reinterpret the historical rotation
// journal for a different Worker as authority over the new listener.
func TestPinnedFrontAfterOverlapPreservesFixedHistory(t *testing.T) {
	fixed, first := fixedRotationFixture(t)
	for i, op := range []string{"prepare", "commit"} {
		testkit.NoErr(t, testkit.Err(testNodeWorkerWrite(t, fixed, first, op, first.CreatedAt.Add(time.Duration(i)*time.Second))))
	}
	original := testkit.Must(os.ReadFile(fixed.fixedWorkerBindingsPath()))(t)
	state := selectedRotation(t, fixed, "a")
	overlap, transport := transportFixture()
	overlap.ActiveSlotFile = fixed.ActiveSlotFile
	transport.Retained[0] = workerPin(state)
	transport.Candidate = workerImagePin{"b", strings.Repeat("d", 40), "sha256:" + strings.Repeat("d", 64)}
	overlap.WorkerTransport = string(testkit.Must(json.Marshal(transport))(t))
	step := func(cfg Config, prior NodeWorkerJournal, active ActivationState, pin workerImagePin, uid string, fixed, fromOverlap bool) NodeWorkerJournal {
		t.Helper()
		j := prior
		j.PredecessorProcess, j.PredecessorWorkerUID = prior.CandidateProcess, prior.CandidateWorkerUID
		j.Expected, j.CreatedAt = active, active.UpdatedAt.Add(time.Second)
		j.CandidateProcess, j.CandidateWorkerUID = NodeWorkerProcessDigest("edge-"+uid, "caddy-"+uid), uid
		j.Candidate = ActivationRepairRelease{pin.Slot, "next.p1", pin.Source, pin.Image}
		j.FixedTransport, j.FixedRotation, j.OverlapPredecessor = fixed, false, fromOverlap
		j = testkit.Must(j.Seal())(t)
		testkit.NoErr(t, testkit.Err(testNodeWorkerWrite(t, cfg, j, "prepare", j.CreatedAt)))
		testkit.NoErr(t, testkit.Err(testNodeWorkerWrite(t, cfg, j, "commit", j.CreatedAt.Add(time.Second))))
		return j
	}
	second := step(overlap, first, state, transport.Candidate, "00000000-0000-4000-8000-000000000011", false, false)
	state, found, err := ReadActivationState(fixed.ActiveSlotFile)
	testkit.NoErr(t, err)
	testkit.Require(t, found && second.Progress(state) == NodeWorkerActivated, "overlap was not selected")
	bridge, pins := transportFixture()
	bridge.ActiveSlotFile = fixed.ActiveSlotFile
	pins.Schema, pins.Candidate, pins.HTTP, pins.HTTPS = "fugue.worker-transport-fixed/v1", workerImagePin{}, 0, 0
	pins.Retained[1] = workerPin(state)
	bridge.Slots["b"] = SlotTargets{"127.0.0.1:38080", "127.0.0.1:38443"}
	bridge.WorkerTransport = string(testkit.Must(json.Marshal(pins))(t))
	third := step(bridge, second, state, pins.Retained[0], "00000000-0000-4000-8000-000000000012", true, true)
	state = selectedRotation(t, bridge, "a")
	pins.Retained[1] = workerImagePin{"b", strings.Repeat("e", 40), "sha256:" + strings.Repeat("e", 64)}
	standby, _ := transportFixture()
	standby.ActiveSlotFile = fixed.ActiveSlotFile
	standby.WorkerTransport = string(testkit.Must(json.Marshal(pins))(t))
	testkit.Equal(t, selectedRotation(t, standby, "a"), state)
	fourth := step(standby, third, state, pins.Retained[1], "00000000-0000-4000-8000-000000000013", true, false)
	testkit.Equal(t, fourth.Progress(selectedRotation(t, standby, "b")), NodeWorkerActivated)
	testkit.NoErr(t, bridge.prepareWorkerTransport())
	if _, _, _, ok := NewService(bridge, nil).selectedWorker(bridge); ok {
		t.Fatal("old Front mapped a recycled slot to its retained overlap listener")
	}
	testkit.NoErr(t, testkit.Err(testNodeWorkerWrite(t, standby, fourth, "rollback", fourth.CreatedAt.Add(2*time.Second))))
	testkit.Equal(t, fourth.Progress(selectedRotation(t, standby, "a")), NodeWorkerReverted)
	after := testkit.Must(os.ReadFile(fixed.fixedWorkerBindingsPath()))(t)
	testkit.Require(t, bytes.Equal(original, after), "static cutover changed the earlier rotation journal")
}

func TestRotationBootstrapRequiresExactServingHistory(t *testing.T) {
	for _, mode := range []string{"fixed", "overlap"} {
		t.Run(mode, func(t *testing.T) {
			cfg, next := fixedRotationFixture(t)
			previous := next
			previous.Expected.Generation -= 5
			previous.Expected.UpdatedAt = next.Expected.UpdatedAt.Add(-time.Hour)
			previous.CreatedAt = previous.Expected.UpdatedAt.Add(time.Minute)
			if mode == "overlap" {
				previous.FixedTransport, previous.FixedRotation = false, false
			}
			previous = testkit.Must(previous.Seal())(t)
			testkit.NoErr(t, cfg.stageFixedWorkerBinding(NodeWorkerJournal{}, previous, nil))
			if _, err := ObserveFixedWorkerRotation(cfg, next.Recipient); err == nil {
				t.Fatal("an older history alone authorized the new activation")
			}
			var declaration workerTransportDeclaration
			testkit.NoErr(t, json.Unmarshal([]byte(cfg.WorkerTransport), &declaration))
			baseline := next.Expected
			declaration.Bootstrap = &baseline
			cfg.WorkerTransport = string(testkit.Must(json.Marshal(declaration))(t))
			testkit.Equal(t, selectedRotation(t, cfg, baseline.ActiveSlot), baseline)
			baseline.Generation++
			altered := cfg
			altered.WorkerTransport = string(testkit.Must(json.Marshal(declaration))(t))
			if _, err := ObserveFixedWorkerRotation(altered, next.Recipient); err == nil {
				t.Fatal("reused an image pin for a different generation")
			}
			before := testkit.Must(os.ReadFile(cfg.fixedWorkerBindingsPath()))(t)
			testkit.NoErr(t, os.WriteFile(cfg.fixedWorkerBindingsPath(), []byte("{}"), 0600))
			if _, err := ObserveFixedWorkerRotation(cfg, next.Recipient); err == nil {
				t.Fatal("bootstrap bypassed a malformed binding")
			}
			testkit.NoErr(t, os.WriteFile(cfg.fixedWorkerBindingsPath(), before, 0600))
			for i, op := range []string{"prepare", "commit", "rollback"} {
				_, err := testNodeWorkerWrite(t, cfg, next, op, next.CreatedAt.Add(time.Duration(i)*time.Second))
				testkit.NoErr(t, err)
				slot := next.Expected.ActiveSlot
				if op == "commit" {
					slot = next.Candidate.Slot
				}
				selectedRotation(t, cfg, slot)
			}
		})
	}
}
