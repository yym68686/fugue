package edgegroupfront

import (
	"fugue/internal/testkit"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestPublicationPreparationPreservesTrafficAndFencesActivation(t *testing.T) {
	now := time.Now().UTC()
	path := filepath.Join(t.TempDir(), "activation.json")
	initial, err := ApplyActivationCAS(path, activationRequest(ActivationOperationInit, 0, "a", "a", "old.p1.r0", 0), now)
	testkit.NoErr(t, err)
	request := activationRequest(ActivationOperationPromote, 1, "a", "b", "next.p2.r4", 0)
	request.RequirePublicationPreparation = true
	if _, err := ApplyActivationCAS(path, request, now); err == nil {
		t.Fatal("activation accepted without preparation")
	}
	before, _ := os.ReadFile(path)
	p, err := PreparePublication(path, request, now)
	testkit.NoErr(t, err)
	again, err := PreparePublication(path, request, now.Add(time.Second))
	testkit.Require(t, !(err != nil || again != p), "preparation replay renewed the original deadline", err)
	after, _ := os.ReadFile(path)
	testkit.Require(t, !(string(before) != string(after) || !p.Matches(initial.Current, "b", testActivationCommit, now)), "preparation mutated traffic or lost predecessor")
	wrong := request
	wrong.BundleGeneration = "other.p3.r4"
	if _, err := PreparePublication(path, wrong, now); err == nil {
		t.Fatal("conflicting preparation replaced live record")
	}
	if _, err := ApplyActivationCAS(path, wrong, now); err == nil {
		t.Fatal("preparation granted different publication")
	}
	if _, err := ApplyActivationCAS(path, request, p.ExpiresAt); err == nil {
		t.Fatal("expired preparation activated traffic")
	}
	activated, err := ApplyActivationCAS(path, request, now.Add(time.Second))
	testkit.Require(t, !(err != nil || activated.Current.ActiveSlot != "b"), "prepared activation failed", err)
	testkit.Require(t, !p.Matches(activated.Current, "b", testActivationCommit, now.Add(time.Second)), "old preparation survived activation fence")
	rollback := activationRequest(ActivationOperationRollback, 2, "b", "a", "old.p1.r0", 2)
	if _, err := ApplyActivationCAS(path, rollback, now.Add(2*time.Second)); err != nil {
		t.Fatal("configuration recovery depends on preparation", err)
	}
}

func TestPublicationPreparationRejectsChangedPredecessorAndIdentity(t *testing.T) {
	now := time.Now().UTC()
	path := filepath.Join(t.TempDir(), "activation.json")
	initial, err := ApplyActivationCAS(path, activationRequest(ActivationOperationInit, 0, "a", "a", "old.p1.r0", 0), now)
	testkit.NoErr(t, err)
	p, err := PreparePublication(path, activationRequest(ActivationOperationPromote, 1, "a", "b", "next.p2.r4", 0), now)
	testkit.NoErr(t, err)
	for name, change := range map[string]func(*ActivationState){
		"generation": func(s *ActivationState) { s.Generation++ }, "group": func(s *ActivationState) { s.GroupID = "edge-group-other" },
		"slot": func(s *ActivationState) { s.ActiveSlot = "b" }, "bundle": func(s *ActivationState) { s.BundleGeneration = "other" },
	} {
		t.Run(name, func(t *testing.T) {
			s := initial.Current
			change(&s)
			testkit.Require(t, !p.Matches(s, "b", testActivationCommit, now), "changed predecessor accepted")
		})
	}
	testkit.Require(t, !(p.Matches(initial.Current, "a", testActivationCommit, now) || p.Matches(initial.Current, "b", "different-code", now) || p.Matches(initial.Current, "b", testActivationCommit, now.Add(-time.Second))), "foreign or future preparation accepted")
	testkit.NoErr(t, os.Chmod(path+".prepared", 0o644))
	if _, _, err := ReadPublicationPreparation(path); err == nil {
		t.Fatal("nonprivate preparation accepted")
	}
}
