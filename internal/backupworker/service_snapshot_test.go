package backupworker

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"fugue/internal/backuprestore"
	"fugue/internal/model"
	"fugue/internal/runtime"
)

type snapshotObject = map[string]any

type snapshotLab struct {
	app              model.App
	backend          model.BackupBackend
	claimUID         string
	snapshot, backup snapshotObject
	creates          int
	transferred      string
	config           []byte
	manifest         []byte
	lock             sync.Mutex
	block            []byte
	storedBlocks     map[string][]byte
	failAfterAccept  string
	recorded         int
}

func newSnapshotLab(t *testing.T) *snapshotLab {
	t.Helper()
	t.Setenv(LonghornBackupEnabledEnv, "true")
	t.Setenv("FUGUE_BACKUP_SERVICE_SNAPSHOTS", "true")
	t.Setenv(longhornBackupTargetEnv, "default")
	t.Setenv(LonghornBackupNamespaceEnv, "longhorn-system")
	s := &snapshotLab{claimUID: "claim1", transferred: "4096", block: make([]byte, 4096)}
	copy(s.block, []byte("service A private recovery point"))
	s.app = model.App{ID: "app-a", TenantID: "tenant", ProjectID: "project", Name: "service-a", Spec: model.AppSpec{
		RuntimeID: "worker", Replicas: 1, PersistentStorage: &model.AppPersistentStorageSpec{
			Mode: model.AppPersistentStorageModeMovableRWO, StorageClassName: model.AppStorageClassFugueLonghornRWO,
		},
	}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.lock.Lock()
		defer s.lock.Unlock()
		var data []byte
		switch {
		case strings.HasSuffix(r.URL.Path, ".blk"):
			data = s.storedBlocks[path.Base(r.URL.Path)]
		case strings.HasSuffix(r.URL.Path, ".cfg"):
			data = s.config
		case strings.HasSuffix(r.URL.Path, "/persistent-storage/manifest.json"):
			if r.Method == "PUT" {
				b, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
					return
				}
				s.manifest = b
				return
			}
			data = s.manifest
		default:
			t.Errorf("unscoped repository operation %s", r.URL.Path)
			w.WriteHeader(403)
			return
		}
		if data == nil {
			w.WriteHeader(404)
			return
		}
		w.Header().Set("Content-Length", fmt.Sprint(len(data)))
		w.Header().Set("ETag", `"v1"`)
		if r.Method == "GET" {
			_, _ = w.Write(data)
		}
	}))
	t.Cleanup(server.Close)
	s.backend = model.BackupBackend{ID: "repository", FugueManaged: true, Provider: model.DataBackendProviderCloudflareR2, Bucket: "bucket", Prefix: "root", Endpoint: server.URL, Credentials: model.DataBackendCredentials{AccessKeyID: "test", SecretAccessKey: "test-only"}}
	return s
}
func (s *snapshotLab) CloseIdleConnections()            {}
func (s *snapshotLab) GetApp(string) (model.App, error) { return s.app, nil }
func (s *snapshotLab) BackupBackendForClaim(context.Context, model.BackupRun, string, bool) (model.BackupBackend, error) {
	return s.backend, nil
}
func (s *snapshotLab) CreateBackupArtifactForRun(a model.BackupArtifact, token string) (model.BackupArtifact, error) {
	if token != "claim" {
		return a, errors.New("lease lost")
	}
	s.recorded++
	a = model.NormalizeBackupArtifact(a)
	raw, _ := json.Marshal(a.Manifest)
	a.ManifestDigest = fmt.Sprintf("%x", sha256.Sum256(raw))
	return a, nil
}
func copyResponse(v, out any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, out)
}

func (s *snapshotLab) GetJSON(_ context.Context, path string, out any) error {
	ns := runtime.NamespaceForTenant(s.app.TenantID)
	claim := runtime.PersistentStoragePVCName(s.app, *s.app.Spec.PersistentStorage)
	class := s.app.Spec.PersistentStorage.StorageClassName
	labels := snapshotObject{runtime.FugueLabelManagedBy: runtime.FugueLabelManagedByValue, runtime.FugueLabelTenantID: "tenant", runtime.FugueLabelProjectID: "project", runtime.FugueLabelAppID: "app-a"}
	var v any
	switch {
	case strings.Contains(path, "/persistentvolumeclaims?fieldSelector=metadata.name%3D"+claim):
		v = snapshotObject{"metadata": snapshotObject{"uid": s.claimUID, "name": claim, "namespace": ns, "labels": labels}, "spec": snapshotObject{"volumeName": "pv", "storageClassName": class, "accessModes": []string{"ReadWriteOnce"}}, "status": snapshotObject{"phase": "Bound"}}
		v = snapshotObject{"items": []any{v}}
	case path == "/api/v1/persistentvolumes/pv":
		v = snapshotObject{"metadata": snapshotObject{"name": "pv", "uid": "pv1"}, "spec": snapshotObject{"storageClassName": class, "claimRef": snapshotObject{"uid": s.claimUID, "namespace": ns, "name": claim}, "csi": snapshotObject{"driver": "driver.longhorn.io", "volumeHandle": "vol"}}, "status": snapshotObject{"phase": "Bound"}}
	case strings.HasSuffix(path, "/volumes/vol"):
		v = snapshotObject{"metadata": snapshotObject{"name": "vol", "uid": "volume1"}, "spec": snapshotObject{"accessMode": "rwo", "backupTargetName": "default"}, "status": snapshotObject{"state": "detached", "restoreRequired": false, "kubernetesStatus": snapshotObject{"namespace": ns, "pvcName": claim, "pvName": "pv"}}}
	case strings.HasSuffix(path, "/backuptargets/default"):
		v = snapshotObject{"spec": snapshotObject{"backupTargetURL": "s3://bucket@auto/root/longhorn"}, "status": snapshotObject{"available": true}}
	case strings.Contains(path, "/snapshots?"), strings.Contains(path, "/backups?"):
		items := []any{}
		if s.snapshot != nil && strings.Contains(path, "/snapshots?") {
			items = append(items, s.snapshot)
		}
		if s.backup != nil && strings.Contains(path, "/backups?") {
			items = append(items, s.backup)
		}
		v = snapshotObject{"items": items}
	case strings.Contains(path, "/snapshots/"):
		v = s.snapshot
	case strings.Contains(path, "/backups/"):
		v = s.backup
	default:
		return fmt.Errorf("unexpected k8s read %s", path)
	}
	return copyResponse(v, out)
}
func (s *snapshotLab) CreateJSON(_ context.Context, path string, body, out any) error {
	var v snapshotObject
	if err := copyResponse(body, &v); err != nil {
		return err
	}
	meta := v["metadata"].(snapshotObject)
	name := meta["name"].(string)
	meta["uid"] = "uid-" + name
	s.creates++
	kind := v["kind"].(string)
	switch kind {
	case "Snapshot":
		if s.snapshot != nil {
			return errors.New("duplicate snapshot")
		}
		v["status"] = snapshotObject{"readyToUse": true}
		s.snapshot = v
	case "Backup":
		if s.backup != nil || s.snapshot == nil || v["spec"].(snapshotObject)["backupMode"] != "incremental" {
			return errors.New("unexpected backup")
		}
		v["status"] = snapshotObject{"state": "Completed", "snapshotName": name, "volumeName": "vol", "volumeSize": "8192", "newlyUploadDataSize": s.transferred, "backupTargetName": "default", "url": "s3://bucket@auto/root/longhorn?backup=" + name + "&volume=vol"}
		s.backup = v
		stamp := time.Now().UTC().Truncate(time.Second)
		s.lock.Lock()
		defer s.lock.Unlock()
		n := 4096
		if len(s.block) > 4096 {
			n = 2 << 20
			v["status"].(snapshotObject)["volumeSize"] = fmt.Sprint(len(s.block))
		}
		s.storedBlocks = map[string][]byte{}
		blocks := []snapshotObject{}
		for off := 0; off < len(s.block); off += n {
			block := s.block[off : off+n]
			if bytes.Count(block, []byte{0}) == n {
				continue
			}
			h := sha512.Sum512(block)
			digest := fmt.Sprintf("%x", h[:32])
			blocks = append(blocks, snapshotObject{"Offset": off, "BlockChecksum": digest})
			var b bytes.Buffer
			gz := gzip.NewWriter(&b)
			if _, err := gz.Write(block); err != nil {
				return err
			}
			if err := gz.Close(); err != nil {
				return err
			}
			s.storedBlocks[digest+".blk"] = b.Bytes()
		}
		s.config, _ = json.Marshal(snapshotObject{"Name": name, "VolumeName": "vol", "SnapshotName": name, "CreatedTime": stamp, "SnapshotCreatedAt": stamp.Add(-time.Minute), "Size": fmt.Sprint(n * len(blocks)), "CompressionMethod": "gzip", "Parameters": snapshotObject{"backup-block-size": fmt.Sprint(n)}, "Blocks": blocks})
	default:
		return fmt.Errorf("unexpected Kubernetes write %s", path)
	}
	if s.failAfterAccept == kind {
		s.failAfterAccept = ""
		return errors.New("lost POST response")
	}
	return copyResponse(v, out)
}

func (s *snapshotLab) run(t *testing.T) (LonghornEngine, model.BackupRun) {
	t.Helper()
	e := LonghornEngine{Store: s, NewClient: func() (LonghornClient, error) { return s, nil }}
	target := model.BackupTarget{Type: model.BackupTargetPersistentStorage, AppID: s.app.ID, TenantID: s.app.TenantID, ProjectID: s.app.ProjectID, RuntimeID: s.app.Spec.RuntimeID, ProtectionRequirement: model.BackupOnlineSnapshot}
	target, engine, err := ResolveEngine(target, "", false)
	if err != nil || engine != model.BackupEngineLonghornSnapshot {
		t.Fatal(engine, err)
	}
	target, err = e.EnrollService(t.Context(), s.app, target, s.backend)
	if err != nil {
		t.Fatal(err)
	}
	return e, model.BackupRun{ID: "run-a", Target: target, LeaseOwner: "claim", TenantID: target.TenantID, ProjectID: target.ProjectID, AppID: target.AppID, BackendID: s.backend.ID}
}

func TestServiceVolumeSnapshotIncremental(t *testing.T) {
	for _, delta := range []string{"4096", "120", "0", ""} {
		t.Run("upload-"+delta, func(t *testing.T) {
			s := newSnapshotLab(t)
			s.transferred = delta
			e, run := s.run(t)
			outputs, err := e.RunService(t.Context(), run, s.app)
			if err != nil || len(outputs) != 1 || s.recorded != 1 {
				t.Fatalf("missing artifact %v, writes %d", err, s.creates)
			}
			a := outputs[0]
			if !backuprestore.Eligible(a, s.app) || a.LogicalBytes != 8192 || delta == "" && a.UploadedBytes != nil ||
				delta != "" && (a.UploadedBytes == nil || fmt.Sprint(*a.UploadedBytes) != delta || *a.UploadedBytes != a.SizeBytes) {
				t.Fatalf("invalid identity or usage %+v", a)
			}
			s.claimUID = "replacement"
			config, err := RecoveryConfig(t.Context(), s.backend, a)
			if err != nil {
				t.Fatal(err)
			}
			proof, err := backuprestore.ExpectedProof(config, a.LogicalBytes)
			if err != nil || proof.Verify(strings.NewReader(string(s.block)+strings.Repeat("\x00", 4096))) != nil {
				t.Fatal("proof mismatch", err)
			}
			s.lock.Lock()
			s.config = append(s.config, ' ')
			s.lock.Unlock()
			if _, err = RecoveryConfig(t.Context(), s.backend, a); err == nil {
				t.Fatal("rewritten remote config was trusted")
			}
			if _, err = e.RunService(t.Context(), run, s.app); err == nil || s.recorded != 1 || s.creates != 2 {
				t.Fatal("reused replaced claim")
			}
		})
	}
}

func TestServiceSnapshotReconcilesLostResponses(t *testing.T) {
	for _, obj := range []string{"Snapshot", "Backup"} {
		t.Run(obj, func(t *testing.T) {
			s := newSnapshotLab(t)
			s.failAfterAccept = obj
			e, run := s.run(t)
			if _, err := e.RunService(t.Context(), run, s.app); err == nil || s.recorded != 0 {
				t.Fatal("unexpected success after response loss")
			}
			if _, err := e.RunService(t.Context(), run, s.app); err != nil || s.creates != 2 || s.recorded != 1 {
				t.Fatalf("replay duplicated operation or lost artifact: %v", err)
			}
		})
	}
}
func TestServiceSnapshotNeverFallsBack(t *testing.T) {
	s := newSnapshotLab(t)
	e, run := s.run(t)
	for _, modify := range []func(*model.AppPersistentStorageSpec){
		func(p *model.AppPersistentStorageSpec) { p.CapacityScope = model.StorageScopeAccount },
		func(p *model.AppPersistentStorageSpec) { p.ClaimName = "foreign" },
		func(p *model.AppPersistentStorageSpec) { p.WriterPolicy = model.AppStorageWriterPolicyAllowOverlap },
		func(p *model.AppPersistentStorageSpec) { p.SharedSubPath = "other" },
	} {
		spec := *s.app.Spec.PersistentStorage
		modify(&spec)
		app := s.app
		app.Spec.PersistentStorage = &spec
		if _, err := e.RunService(t.Context(), run, app); err == nil || s.creates != 0 {
			t.Fatal("snapshot of unverified source")
		}
	}
	legacy := model.NormalizeBackupPolicy(model.BackupPolicy{Target: model.BackupTarget{Type: model.BackupTargetPersistentStorage, Engine: model.BackupEngineLogicalPGDump}})
	if legacy.Engine != model.BackupEngineFileArchive {
		t.Fatal("changed legacy archive strategy")
	}
	if _, _, err := ResolveEngine(run.Target, model.BackupEngineLogicalPGDump, false); err == nil {
		t.Fatal("silent logical fallback")
	}
}

func TestServiceSnapshotRepositoryIsPlatformOwned(t *testing.T) {
	s := newSnapshotLab(t)
	e, run := s.run(t)
	for _, name := range []string{"tenant", "external"} {
		b := s.backend
		if name == "tenant" {
			b.TenantID = s.app.TenantID
		} else {
			b.FugueManaged = false
		}
		if _, err := e.EnrollService(t.Context(), s.app, run.Target, b); err == nil {
			t.Fatal("enrolled unapproved repository")
		}
		s.backend = b
		if _, err := e.RunService(t.Context(), run, s.app); err == nil || s.creates != 0 {
			t.Fatal("wrote a snapshot before verifying the repository")
		}
		s.backend.TenantID = ""
		s.backend.FugueManaged = true
	}
}
