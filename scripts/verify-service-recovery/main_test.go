package main

import (
	"bytes"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"fugue/internal/model"
)

func TestOfflineRecoveryIndex(t *testing.T) {
	image := make([]byte, 8192)
	copy(image, "committed")
	sum := sha512.Sum512(image[:4096])
	stamp := "2026-07-12T00:00:00Z"
	cfg := []byte(fmt.Sprintf(`{"Name":"b","VolumeName":"v","SnapshotName":"s","CreatedTime":"%s","SnapshotCreatedAt":"%s","Size":"4096","CompressionMethod":"gzip","Parameters":{"backup-block-size":"4096"},"Blocks":[{"Offset":0,"BlockChecksum":"%x"}]}`, stamp, stamp, sum[:32]))
	e := entry{ID: "a", Tenant: "tenant", Project: "project", App: "app", Backend: "repository", Key: "apps/tenant/project/app/r/persistent-storage/manifest.json"}
	m := model.NormalizeBackupManifest(model.BackupManifest{
		ArtifactID: e.ID, RunID: "r", ManifestObjectKey: e.Key, Kind: model.BackupArtifactKindLonghornSnapshot,
		Target: model.BackupTarget{Type: model.BackupTargetPersistentStorage, Engine: model.BackupEngineLonghornSnapshot,
			AppID: e.App, TenantID: e.Tenant, ProjectID: e.Project, SourceID: "service", SourceRevision: "generation"},
		LogicalBytes: int64(len(image)), CreatedAt: time.Date(2026, 7, 12, 0, 1, 0, 0, time.UTC),
		Metadata: map[string]string{"repository_verification": "config_verified", "manifest_version": "2", "source_scope": "service_volume",
			"remote_verified_at": stamp, "recovery_point_at": stamp, "config_sha256": fmt.Sprintf("%x", sha256.Sum256(cfg)),
			"longhorn_backup_name": "b", "volume_name": "v", "snapshot_name": "s", "longhorn_backup_url": "s3://private?backup=b&volume=v"},
	})
	raw, _ := json.MarshalIndent(m, "", "  ")
	canonical, _ := json.Marshal(m)
	e.Digest = fmt.Sprintf("%x", sha256.Sum256(canonical))
	catalog, _ := json.Marshal(e)
	dir := t.TempDir()
	file := func(name string, b []byte) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, b, 0600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	args := []string{file("catalog", catalog), file("manifest", raw), file("config", cfg), file("image", image)}
	for i := 3; i <= 4; i++ {
		var out bytes.Buffer
		if err := verify(args[:i], &out); err != nil {
			t.Fatal(err)
		}
		var record index
		if json.Unmarshal(out.Bytes(), &record) != nil || record.entry != e || record.SourceRevision != "generation" ||
			record.Verified != (i == 4) || bytes.Contains(out.Bytes(), []byte("private")) {
			t.Fatalf("invalid recovery verdict %q", out.String())
		}
	}
	image[len(image)-1] = 1
	for _, tc := range []struct {
		name string
		pos  int
		data []byte
	}{
		{"wrong project", 0, bytes.ReplaceAll(catalog, []byte(`"project"`), []byte(`"other"`))},
		{"missing anchor", 0, []byte("{}")},
		{"foreign manifest", 1, bytes.ReplaceAll(raw, []byte("service"), []byte("neighbor"))},
		{"extra field", 1, bytes.Replace(raw, []byte("{"), []byte(`{"ignored":true,`), 1)},
		{"configuration changed", 2, append(cfg, ' ')},
		{"missing block", 3, image[:4096]},
		{"unexpected data in a hole", 3, image},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := append([]string(nil), args...)
			input[tc.pos] = file("invalid", tc.data)
			var out bytes.Buffer
			if verify(input, &out) == nil || out.Len() != 0 {
				t.Fatal("unverified recovery was accepted")
			}
		})
	}
}
