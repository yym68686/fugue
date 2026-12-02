package store

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"fugue/internal/store/internal/storagepolicy"
)

type storagePolicySnapshot = storagepolicy.Snapshot
type compilerInputCodecPolicy = storagepolicy.Toggle
type compilerInputBlockPolicy = storagepolicy.BlockPolicy

func updateStoragePolicy(t testing.TB, s *Store, update func(*storagePolicySnapshot)) {
	t.Helper()
	settings := s.storagePolicy.Snapshot()
	update(&settings)
	dir := t.TempDir()
	write := func(name string, value any) {
		t.Helper()
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	settings.Policy.Version = 1
	write("policy.json", settings.Policy)
	for name, policy := range map[string]storagepolicy.Toggle{
		"compiler-input-codec.json":        settings.Codec.Policy,
		"compiler-input-shared.json":       settings.Shared.Policy,
		"compiler-input-separated.json":    settings.Separated.Policy,
		"artifact-content-references.json": settings.ArtifactReferences.Policy,
	} {
		if policy.Version != 0 {
			write(name, policy)
		}
	}
	if settings.Blocks.Version != 0 {
		write("compiler-input-blocks.json", settings.Blocks)
	}
	s.storagePolicy.Refresh(filepath.Join(dir, "policy.json"), nil)
}

func TestStoreRunsStoragePolicy(t *testing.T) {
	s := &Store{}
	dir := t.TempDir()
	path := filepath.Join(dir, "policy.json")
	p := StoragePolicy{Version: 1, CompilerInputChunks: true, CheckpointPages: true, DatabaseMaxOpen: 32, DatabaseMaxIdle: 8, DatabaseIdleSeconds: 60}
	raw, _ := json.Marshal(p)
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { s.RunStoragePolicy(ctx, path); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	deadline := time.Now().Add(time.Second)
	for s.StoragePolicy() != p && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if s.StoragePolicy() != p {
		t.Fatal("policy not loaded")
	}
}
