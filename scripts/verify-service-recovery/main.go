// Command verify-service-recovery checks an independent catalog entry and
// downloaded recovery material offline. It never mounts the image or calls a
// cluster, database or object store.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"

	"fugue/internal/backuprestore"
	"fugue/internal/backupworker"
	"fugue/internal/model"
)

type entry struct {
	ID      string `json:"id"`
	Tenant  string `json:"tenant_id"`
	Project string `json:"project_id"`
	App     string `json:"app_id"`
	Backend string `json:"backend_id"`
	Key     string `json:"manifest_object_key"`
	Digest  string `json:"manifest_digest"`
}

type index struct {
	entry
	SourceRevision string              `json:"source_revision"`
	DataTime       string              `json:"recovery_point_at"`
	Bytes          int64               `json:"logical_bytes"`
	Proof          backuprestore.Proof `json:"proof"`
	Verified       bool                `json:"restored_image_verified"`
}

// Only the identity and digest in the independently retained catalog are
// trusted. A self-consistent pair of objects in the repository is insufficient.
func rebuild(e entry, raw, config []byte) (index, error) {
	var m model.BackupManifest
	if e.ID == "" || e.Backend == "" || json.Unmarshal(raw, &m) != nil {
		return index{}, errors.New("incomplete independent entry or manifest")
	}
	m = model.NormalizeBackupManifest(m)
	canonical, err := json.Marshal(m)
	if err != nil || fmt.Sprintf("%x", sha256.Sum256(canonical)) != e.Digest {
		return index{}, errors.New("manifest does not match the independent digest")
	}
	encoded, err := json.MarshalIndent(m, "", "  ")
	if err != nil || !bytes.Equal(raw, encoded) {
		return index{}, errors.New("unexpected remote manifest encoding")
	}
	a := model.BackupArtifact{
		ID: e.ID, TenantID: e.Tenant, ProjectID: e.Project, AppID: e.App, BackendID: e.Backend, ManifestObjectKey: e.Key,
		ManifestDigest: e.Digest, Manifest: m, PolicyID: m.PolicyID, RunID: m.RunID, Target: m.Target,
		Kind: m.Kind, LogicalBytes: m.LogicalBytes, Status: model.BackupArtifactStatusActive,
	}
	if !backuprestore.Eligible(a, model.App{ID: e.App, TenantID: e.Tenant, ProjectID: e.Project}) ||
		e.Key != path.Join("apps", e.Tenant, e.Project, e.App, m.RunID, "persistent-storage", "manifest.json") {
		return index{}, errors.New("entry does not identify this service volume recovery point")
	}
	if fmt.Sprintf("%x", sha256.Sum256(config)) != m.Metadata["config_sha256"] {
		return index{}, errors.New("Longhorn configuration differs from the verified recovery point")
	}
	if _, err := backupworker.ValidateLonghornConfig(config, m); err != nil {
		return index{}, err
	}
	proof, err := backuprestore.ExpectedProof(config, m.LogicalBytes)
	if err != nil {
		return index{}, err
	}
	return index{entry: e, SourceRevision: m.Target.SourceRevision, DataTime: m.Metadata["recovery_point_at"], Bytes: m.LogicalBytes, Proof: proof}, nil
}

func readDocument(file string, limit int64) ([]byte, error) {
	f, err := os.Open(file)
	if err != nil {
		return nil, errors.New("cannot open recovery document")
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || int64(len(raw)) > limit {
		return nil, errors.New("unreadable or oversized recovery document")
	}
	return raw, nil
}

func verify(args []string, output io.Writer) error {
	if len(args) != 3 && len(args) != 4 {
		return errors.New("usage: verify-service-recovery catalog-entry.json manifest.json backup.cfg [restored.img]")
	}
	catalog, err := readDocument(args[0], 64<<10)
	var e entry
	if err != nil || json.Unmarshal(catalog, &e) != nil {
		return errors.New("invalid independent catalog entry")
	}
	raw, err := readDocument(args[1], 1<<20)
	if err != nil {
		return err
	}
	cfg, err := readDocument(args[2], 16<<20)
	if err != nil {
		return err
	}
	record, err := rebuild(e, raw, cfg)
	if err != nil {
		return err
	}
	if len(args) == 4 {
		image, err := os.Open(args[3])
		if err != nil {
			return errors.New("cannot open isolated restored image")
		}
		defer image.Close()
		if err := record.Proof.Verify(image); err != nil {
			return errors.New("isolated image does not match the recovery point")
		}
		record.Verified = true
	}
	return json.NewEncoder(output).Encode(record)
}

func main() {
	if err := verify(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
