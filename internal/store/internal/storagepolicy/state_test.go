package storagepolicy

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestStoragePolicyRetainsLastGoodValueAndRecovers(t *testing.T) {
	var state State
	path := filepath.Join(t.TempDir(), "policy.json")
	writePolicy(t, path, `{"version":1,"compiler_input_chunks":true,"checkpoint_pages":true,"database_max_open":32,"database_max_idle":8,"database_idle_seconds":60}`)
	state.Refresh(path, nil)
	before := state.Snapshot()
	want := Policy{Version: 1, CompilerInputChunks: true, CheckpointPages: true, DatabaseMaxOpen: 32, DatabaseMaxIdle: 8, DatabaseIdleSeconds: 60}
	if before.Policy != want || before.ReadFailed || before.LoadedAt.IsZero() {
		t.Fatalf("valid policy was not loaded: %#v", before)
	}
	for _, raw := range []string{`{"version":2}`, `{"version":1,"database_max_open":2,"database_max_idle":3,"database_idle_seconds":60}`, `{"version":1,"compiler_input_chunks":true,"secret":"value"}`, `{} {}`, strings.Repeat(" ", maxPolicyBytes+1)} {
		writePolicy(t, path, raw)
		state.Refresh(path, nil)
		if got := state.Snapshot(); got.Policy != want || got.LoadedAt != before.LoadedAt || !got.ReadFailed {
			t.Fatalf("invalid policy replaced the last good value: %#v", got)
		}
	}
	writePolicy(t, path, `{"version":1}`)
	state.Refresh(path, nil)
	if got := state.Snapshot(); got.Policy != (Policy{Version: 1}) || got.ReadFailed {
		t.Fatalf("valid replacement was not loaded: %#v", got)
	}
}

func TestStorageActivationsFailClosedIndependently(t *testing.T) {
	for _, tc := range []struct {
		file        string
		enabled     func(*State) bool
		status      func(Snapshot) Activation
		observeTime bool
	}{
		{"compiler-input-codec.json", (*State).CodecEnabled, func(s Snapshot) Activation { return s.Codec }, true},
		{"compiler-input-shared.json", (*State).SharedEnabled, func(s Snapshot) Activation { return s.Shared }, true},
		{"compiler-input-separated.json", (*State).SeparatedEnabled, func(s Snapshot) Activation { return s.Separated }, false},
		{"artifact-content-references.json", (*State).ArtifactReferencesEnabled, func(s Snapshot) Activation { return s.ArtifactReferences }, false},
	} {
		t.Run(tc.file, func(t *testing.T) {
			var state State
			dir := t.TempDir()
			base := filepath.Join(dir, "policy.json")
			path := filepath.Join(dir, tc.file)
			writePolicy(t, base, `{"version":1,"compiler_input_chunks":true}`)
			for _, input := range []struct {
				raw     string
				enabled bool
				failed  bool
			}{
				{`{"version":1,"enabled":true}`, true, false},
				{`{"version":1,"enabled":false}`, false, false},
				{`{"version":1,"enabled":true,"delete_history":true}`, false, true},
				{`{"version":2,"enabled":true}`, false, true},
				{`{"version":1,"enabled":"true"}`, false, true},
				{`{"version":1,"enabled":true} {}`, false, true},
				{`{`, false, true},
				{"", false, true},
			} {
				writePolicy(t, path, input.raw)
				state.Refresh(base, nil)
				got := state.Snapshot()
				status := tc.status(got)
				if tc.enabled(&state) != input.enabled || status.ReadFailed != input.failed || status.ObservedAt.IsZero() == tc.observeTime || !got.Policy.CompilerInputChunks || got.ReadFailed {
					t.Fatalf("activation %q changed unexpectedly: %#v", input.raw, got)
				}
			}
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			state.Refresh(base, nil)
			if tc.enabled(&state) || tc.status(state.Snapshot()).ReadFailed {
				t.Fatal("missing declaration must disable the writer without a read failure")
			}
		})
	}
}

func TestCompilerInputBlockPolicy(t *testing.T) {
	for _, raw := range []string{`{"version":1,"minimum_bytes":256,"boundary_bits":4}`, `{"version":1,"minimum_bytes":4096}`} {
		if _, err := parseBlocks([]byte(raw)); err != nil {
			t.Fatal(err)
		}
	}
	for _, raw := range []string{`{"version":2,"minimum_bytes":256}`, `{"version":1,"minimum_bytes":0}`, `{"version":1,"minimum_bytes":256,"boundary_bits":5}`, `{"version":1,"minimum_bytes":256,"rewrite_history":true}`} {
		if _, err := parseBlocks([]byte(raw)); err == nil {
			t.Fatal("unsafe profile accepted")
		}
	}
}

func writePolicy(t *testing.T, path, raw string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
}
