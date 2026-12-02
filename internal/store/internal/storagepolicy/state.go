// Package storagepolicy owns the Store's live storage configuration and
// activation declarations. Enabling a writer is independent of reading its
// format, so a rollback reader can continue serving existing content.
package storagepolicy

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const maxPolicyBytes = 4096

type Policy struct {
	Version             int  `json:"version"`
	CompilerInputChunks bool `json:"compiler_input_chunks"`
	CheckpointPages     bool `json:"checkpoint_pages"`
	DatabaseMaxOpen     int  `json:"database_max_open"`
	DatabaseMaxIdle     int  `json:"database_max_idle"`
	DatabaseIdleSeconds int  `json:"database_idle_seconds"`
}

type Toggle struct {
	Version int  `json:"version"`
	Enabled bool `json:"enabled"`
}

type BlockPolicy struct {
	Version      int `json:"version"`
	MinimumBytes int `json:"minimum_bytes"`
	BoundaryBits int `json:"boundary_bits,omitempty"`
}

type Activation struct {
	Policy     Toggle
	ReadFailed bool
	ObservedAt time.Time
}

type Snapshot struct {
	Policy               Policy
	LoadedAt             time.Time
	ReadFailed           bool
	Codec                Activation
	Shared               Activation
	Separated            Activation
	ArtifactReferences   Activation
	Blocks               BlockPolicy
	BlocksReadFailed     bool
	ArtifactDedupeRows   int64
	ArtifactDedupeFailed bool
}

type State struct {
	mu       sync.RWMutex
	snapshot Snapshot
}

func (s *State) Policy() Policy {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snapshot.Policy
}

func (s *State) Snapshot() Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snapshot
}

func (s *State) CodecEnabled() bool              { return s.enabled(&s.snapshot.Codec) }
func (s *State) SharedEnabled() bool             { return s.enabled(&s.snapshot.Shared) }
func (s *State) SeparatedEnabled() bool          { return s.enabled(&s.snapshot.Separated) }
func (s *State) ArtifactReferencesEnabled() bool { return s.enabled(&s.snapshot.ArtifactReferences) }

func (s *State) enabled(activation *Activation) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return activation.Policy.Version == 1 && activation.Policy.Enabled
}

func (s *State) Blocks() BlockPolicy {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snapshot.Blocks
}

func (s *State) RecordArtifactDedupe(rows int, failed bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapshot.ArtifactDedupeRows += int64(rows)
	s.snapshot.ArtifactDedupeFailed = failed
}

func (s *State) Refresh(path string, db *sql.DB) {
	dir := filepath.Dir(path)
	s.refreshActivation(&s.snapshot.Codec, filepath.Join(dir, "compiler-input-codec.json"), true)
	s.refreshActivation(&s.snapshot.Shared, filepath.Join(dir, "compiler-input-shared.json"), true)
	s.refreshActivation(&s.snapshot.Separated, filepath.Join(dir, "compiler-input-separated.json"), false)
	s.refreshActivation(&s.snapshot.ArtifactReferences, filepath.Join(dir, "artifact-content-references.json"), false)
	blocks, err := readPolicy(filepath.Join(dir, "compiler-input-blocks.json"), parseBlocks)
	s.mu.Lock()
	s.snapshot.Blocks = blocks
	s.snapshot.BlocksReadFailed = err != nil && !os.IsNotExist(err)
	s.mu.Unlock()

	policy, err := readPolicy(path, Parse)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapshot.ReadFailed = err != nil
	if err != nil || policy == s.snapshot.Policy {
		return
	}
	if db != nil {
		db.SetMaxOpenConns(policy.DatabaseMaxOpen)
		db.SetMaxIdleConns(policy.DatabaseMaxIdle)
		db.SetConnMaxIdleTime(time.Duration(policy.DatabaseIdleSeconds) * time.Second)
	}
	s.snapshot.Policy = policy
	s.snapshot.LoadedAt = time.Now().UTC()
}

func (s *State) refreshActivation(dst *Activation, path string, observeTime bool) {
	policy, err := readPolicy(path, parseToggle)
	s.mu.Lock()
	defer s.mu.Unlock()
	dst.Policy = policy
	dst.ReadFailed = err != nil && !os.IsNotExist(err)
	if observeTime {
		dst.ObservedAt = time.Now().UTC()
	}
}

func readPolicy[T any](path string, parse func([]byte) (T, error)) (T, error) {
	var zero T
	f, err := os.Open(path)
	if err != nil {
		return zero, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxPolicyBytes+1))
	if err != nil {
		return zero, err
	}
	policy, err := parse(raw)
	if err != nil {
		return zero, err
	}
	return policy, nil
}

func Parse(raw []byte) (Policy, error) {
	var p Policy
	if len(raw) > maxPolicyBytes {
		return p, errors.New("storage policy exceeds size budget")
	}
	if !decode(raw, &p) || p.Version != 1 || p.DatabaseMaxOpen < 0 || p.DatabaseMaxOpen > 256 || p.DatabaseMaxIdle < 0 || p.DatabaseMaxIdle > 128 || p.DatabaseIdleSeconds < 0 || p.DatabaseIdleSeconds > 3600 || p.DatabaseMaxOpen > 0 && (p.DatabaseMaxIdle > p.DatabaseMaxOpen || p.DatabaseIdleSeconds == 0) {
		return p, errors.New("invalid storage policy")
	}
	return p, nil
}

func parseToggle(raw []byte) (Toggle, error) {
	var p Toggle
	if len(raw) > maxPolicyBytes || !decode(raw, &p) || p.Version != 1 {
		return p, errors.New("invalid storage activation")
	}
	return p, nil
}

func parseBlocks(raw []byte) (BlockPolicy, error) {
	var p BlockPolicy
	if len(raw) > maxPolicyBytes || !decode(raw, &p) || p.Version != 1 {
		return p, errors.New("invalid compiler input block policy")
	}
	if p.BoundaryBits != 0 && p.BoundaryBits != 3 && p.BoundaryBits != 4 {
		return p, errors.New("invalid compiler input boundary bits")
	}
	switch p.MinimumBytes {
	case 256, 2048, 4096, 8192:
		return p, nil
	}
	return p, errors.New("invalid compiler input block minimum")
}

func decode(raw []byte, target any) bool {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	return d.Decode(target) == nil && d.Decode(new(any)) == io.EOF
}
