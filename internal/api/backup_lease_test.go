package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"fugue/internal/backupworker"
	"fugue/internal/model"
	"fugue/internal/store"

	"fugue/internal/testkit"
	coordinationv1 "k8s.io/api/coordination/v1"
)

func TestKubernetesControlPlaneBackupCoordinationLeaseLifecycle(t *testing.T) {
	t.Parallel()

	const (
		namespace = "fugue-system"
		leaseName = "fugue-fugue-control-plane-db-backup"
		runID     = "backup_run_123"
	)
	apiPath := "/apis/coordination.k8s.io/v1/namespaces/" + namespace + "/leases/" + leaseName
	collectionPath := "/apis/coordination.k8s.io/v1/namespaces/" + namespace + "/leases"
	var (
		mu       sync.Mutex
		lease    coordinationv1.Lease
		present  bool
		revision int
	)
	kubeAPI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer test-service-account-token" {
			http.Error(w, "missing service account token", http.StatusUnauthorized)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == apiPath:
			if !present {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(lease)
		case r.Method == http.MethodPost && r.URL.Path == collectionPath:
			if present {
				http.Error(w, "conflict", http.StatusConflict)
				return
			}
			if err := json.NewDecoder(r.Body).Decode(&lease); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if lease.Spec.LeaseDurationSeconds == nil || *lease.Spec.LeaseDurationSeconds <= 0 {
				http.Error(w, "lease duration must be positive", http.StatusUnprocessableEntity)
				return
			}
			revision++
			lease.ResourceVersion = "1"
			present = true
			w.WriteHeader(http.StatusCreated)
		case r.Method == http.MethodPut && r.URL.Path == apiPath:
			var update coordinationv1.Lease
			if err := json.NewDecoder(r.Body).Decode(&update); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if update.Spec.LeaseDurationSeconds == nil || *update.Spec.LeaseDurationSeconds <= 0 {
				http.Error(w, "lease duration must be positive", http.StatusUnprocessableEntity)
				return
			}
			if !present {
				http.NotFound(w, r)
				return
			}
			if update.ResourceVersion != lease.ResourceVersion {
				http.Error(w, "conflict", http.StatusConflict)
				return
			}
			revision++
			update.ResourceVersion = strconv.Itoa(revision)
			lease = update
			w.WriteHeader(http.StatusOK)
		default:
			http.Error(w, "unexpected Kubernetes API request", http.StatusNotFound)
		}
	}))
	t.Cleanup(kubeAPI.Close)

	server := &Server{
		backupCoordination: BackupCoordinationConfig{
			LeaseName:      leaseName,
			LeaseNamespace: namespace,
			LeaseDuration:  120 * time.Second,
			RenewPeriod:    30 * time.Second,
		},
		newClusterNodeClient: func() (*clusterNodeClient, error) {
			return &clusterNodeClient{
				client:      kubeAPI.Client(),
				baseURL:     kubeAPI.URL,
				bearerToken: "test-service-account-token",
			}, nil
		},
	}
	coordinationLease, err := server.newKubernetesControlPlaneBackupCoordinationLease(runID)
	mustNoErr(t, err)
	defer coordinationLease.Close()
	now := time.Date(2026, 7, 14, 12, 0, 0, 0, time.UTC)
	held, err := coordinationLease.TryAcquireOrRenew(context.Background(), now)
	testkit.Requiref(t, !(err != nil || !held), "acquire coordination Lease: held=%v err=%v", held, err)

	mu.Lock()
	created := *lease.DeepCopy()
	mu.Unlock()
	testkit.Requiref(t, !(created.Name != leaseName || created.Namespace != namespace), "unexpected Lease identity: %+v", created.ObjectMeta)
	if created.Spec.HolderIdentity == nil || *created.Spec.HolderIdentity != "backup/"+runID {
		t.Fatalf("unexpected backup holder: %+v", created.Spec.HolderIdentity)
	}
	if created.Spec.LeaseDurationSeconds == nil || *created.Spec.LeaseDurationSeconds != 120 {
		t.Fatalf("unexpected Lease duration: %+v", created.Spec.LeaseDurationSeconds)
	}
	token := created.Annotations[backupworker.CoordinationTokenAnnotation]
	testkit.Requiref(t, !(len(token) != 32 || strings.Trim(token, "0123456789abcdef") != ""), "expected a 128-bit lowercase hex fencing token, got %q", token)

	held, err = coordinationLease.TryAcquireOrRenew(context.Background(), now.Add(30*time.Second))
	testkit.Requiref(t, !(err != nil || !held), "renew coordination Lease: held=%v err=%v", held, err)
	released, err := coordinationLease.Release(context.Background(), now.Add(31*time.Second))
	testkit.Requiref(t, !(err != nil || !released), "release coordination Lease: released=%v err=%v", released, err)
	mu.Lock()
	releasedLease := *lease.DeepCopy()
	mu.Unlock()
	if releasedLease.Spec.HolderIdentity == nil || *releasedLease.Spec.HolderIdentity != "" {
		t.Fatalf("expected empty holder after release: %+v", releasedLease.Spec.HolderIdentity)
	}
	if releasedLease.Spec.LeaseDurationSeconds == nil || *releasedLease.Spec.LeaseDurationSeconds != 120 {
		t.Fatalf("expected schema-valid duration after release: %+v", releasedLease.Spec.LeaseDurationSeconds)
	}
	if got := releasedLease.Annotations[backupworker.CoordinationTokenAnnotation]; got != "" {
		t.Fatalf("expected fencing token to be cleared, got %q", got)
	}
}

func TestExpiredBackupCoordinationHolderRequiresExactStoreProof(t *testing.T) {
	t.Parallel()
	takeOver := func(stateStore *store.Store, requested, holder string) bool {
		return backupworker.CanTakeOverExpiredCoordinationHolder(requested, holder, func(id string) (model.BackupRun, error) {
			return stateStore.GetBackupRun(id, "", true)
		})
	}

	t.Run("same pending run allowed", func(t *testing.T) {
		stateStore, backendID := newBackupCoordinationProofStore(t)
		pending := createBackupCoordinationProofRun(t, stateStore, backendID, model.BackupRunStatusPending)
		testkit.Require(t, takeOver(stateStore, pending.ID, "backup/"+pending.ID), "same pending run should recover its expired execution token")
	})

	t.Run("different terminal run allowed", func(t *testing.T) {
		stateStore, backendID := newBackupCoordinationProofStore(t)
		terminal := createBackupCoordinationProofRun(t, stateStore, backendID, model.BackupRunStatusSucceeded)
		requested := createBackupCoordinationProofRun(t, stateStore, backendID, model.BackupRunStatusPending)
		testkit.Require(t, takeOver(stateStore, requested.ID, "backup/"+terminal.ID), "durably terminal old run should permit expired-holder takeover")
	})

	t.Run("different pending run denied", func(t *testing.T) {
		stateStore, backendID := newBackupCoordinationProofStore(t)
		pending := createBackupCoordinationProofRun(t, stateStore, backendID, model.BackupRunStatusPending)
		testkit.Require(t, !takeOver(stateStore, "backup_run_new", "backup/"+pending.ID), "a different pending run is not proof that the old execution is finished")
	})

	t.Run("running run denied", func(t *testing.T) {
		stateStore, backendID := newBackupCoordinationProofStore(t)
		running := createBackupCoordinationProofRun(t, stateStore, backendID, model.BackupRunStatusRunning)
		testkit.Require(t, !takeOver(stateStore, "backup_run_new", "backup/"+running.ID), "running old run must never be taken over from store status alone")
	})

	t.Run("unknown run denied", func(t *testing.T) {
		stateStore, _ := newBackupCoordinationProofStore(t)
		testkit.Require(t, !takeOver(stateStore, "backup_run_new", "backup/missing"), "missing run must fail closed")
	})

	t.Run("release holder denied", func(t *testing.T) {
		stateStore, _ := newBackupCoordinationProofStore(t)
		testkit.Require(t, !takeOver(stateStore, "backup_run_new", "release/123-1"), "backup worker must never take over a release holder")
	})
}

func newBackupCoordinationProofStore(t *testing.T) (*store.Store, string) {
	t.Helper()
	stateStore := newStoreTestDatabase(t, "")
	backend, err := stateStore.CreateBackupBackend(model.BackupBackend{
		Name:     "coordination-proof-r2",
		Provider: model.DataBackendProviderCloudflareR2,
		Bucket:   "coordination-proof-bucket",
		Endpoint: "https://example.r2.cloudflarestorage.com",
	})
	mustNoErr(t, err)
	return stateStore, backend.ID
}

func createBackupCoordinationProofRun(t *testing.T, stateStore *store.Store, backendID, status string) model.BackupRun {
	t.Helper()
	run, err := stateStore.CreateBackupRun(model.BackupRun{
		Target:    model.BackupTarget{Type: model.BackupTargetControlPlaneDatabase},
		BackendID: backendID,
		Trigger:   model.BackupRunTriggerManual,
		Status:    model.BackupRunStatusPending,
	})
	mustNoErr(t, err)
	if status == model.BackupRunStatusPending {
		return run
	}
	now := time.Now().UTC()
	claimed, err := stateStore.ClaimBackupRun(run.ID, "test-worker", now, 2*time.Minute)
	mustNoErr(t, err)
	if status == model.BackupRunStatusRunning {
		return claimed
	}
	finished, err := stateStore.FinishBackupRun(run.ID, "test-worker", store.BackupRunFinish{
		Status:     status,
		FinishedAt: now.Add(time.Second),
	})
	mustNoErr(t, err)
	return finished
}
