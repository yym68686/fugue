package store

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func validJobRequest(app string) ComputeJobRequest {
	return ComputeJobRequest{AppID: app, Command: []string{"/bin/echo", "result"}, Resources: JobResources{CPU: 200, Memory: 128, Ephemeral: 512}, Timeout: 300, SecretEnv: map[string]string{"INPUT": "one-time-test-only"}}
}

func TestComputeJobInputIsolation(t *testing.T) {
	t.Setenv("FUGUE_DATA_CREDENTIAL_ENCRYPTION_KEY", "")
	t.Setenv("FUGUE_BUNDLE_SIGNING_KEY", "")
	t.Setenv("FUGUE_WORKLOAD_IDENTITY_SIGNING_KEY", "")
	r := validJobRequest("app")
	if _, err := encodeJobInputs("a", r); err == nil {
		t.Fatal("accepted unprotected credentials")
	}
	t.Setenv("FUGUE_BUNDLE_SIGNING_KEY", "disposable-platform-key")
	initial := testkit.Must(encodeJobInputs("a", r))(t)
	if _, err := decodeJobInputs("a", initial); err != nil {
		t.Fatalf("platform envelope was unreadable: %v", err)
	}
	t.Setenv("FUGUE_DATA_CREDENTIAL_ENCRYPTION_KEY", "local-test-cipher-only")
	if _, err := decodeJobInputs("a", initial); err == nil {
		t.Fatal("key selection ignored explicit storage configuration")
	}
	data, err := encodeJobInputs("a", r)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(data, []byte(r.SecretEnv["INPUT"])) {
		t.Fatal("stored raw secret")
	}
	if _, err := decodeJobInputs("another", data); err == nil {
		t.Fatal("a credential was moved to a different job")
	}
	got, err := decodeJobInputs("a", data)
	if err != nil || got.SecretEnv["INPUT"] != r.SecretEnv["INPUT"] {
		t.Fatalf("failed input round trip: %v", err)
	}
	for _, k := range []string{"", "with spaces", strings.Repeat("k", 129)} {
		if r.Validate(k) == nil {
			t.Fatalf("accepted invalid key %q", k)
		}
	}
	r.RestartPolicy = "always"
	if r.Validate("key") == nil {
		t.Fatal("job permits restart")
	}
	r.RestartPolicy = "never"
	r.Resources.Memory = 0
	if r.Validate("key") == nil {
		t.Fatal("unbounded memory accepted")
	}
}

func TestComputeJobCapacityReservationIsNotUsage(t *testing.T) {
	state := storeProjection{ResourceLedger: map[string]resourceLedger{"one": {JobCPU: 500, JobMemory: 512, PendingJobCPU: 500, PendingJobMemory: 512}}}
	occupied := tenantManagedCommittedResourcesWithIndex(&state, newBillingStateIndex(&state), "one")
	if occupied.CPUMilliCores != 500 || occupied.MemoryMebibytes != 512 || occupied.StorageGibibytes != 0 {
		t.Fatalf("wrong reservation: %+v", occupied)
	}
	if hasBillableManagedEnvelope(deliveredResources(&state, "one", occupied)) {
		t.Fatal("pending job activated charges")
	}
	if hasBillableManagedEnvelope(tenantManagedCommittedResourcesWithIndex(&state, newBillingStateIndex(&state), "two")) {
		t.Fatal("cross-tenant reservation")
	}
}

func TestComputeJobPostgresLifecycle(t *testing.T) {
	t.Setenv("FUGUE_DATA_CREDENTIAL_ENCRYPTION_KEY", "local-test-cipher-only")
	s := newStoreTestDatabase(t, "")
	ctx := t.Context()
	tenant := mustCreateTenant(t, s, "Project Compute")
	project := mustCreateProject(t, s, tenant.ID, "batch", "")
	testkit.NoErr(t, testkit.Err(s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{CPUMilliCores: 500, MemoryMebibytes: 1024})))
	testkit.NoErr(t, testkit.Err(s.SetTenantBillingBalance(tenant.ID, 1000, nil)))
	app := deployBillingTestApp(t, s, tenant.ID, project.ID, "workspace", model.AppSpec{Replicas: 1, Image: "registry.example.org/tools/shell:stable", NetworkMode: model.AppNetworkModeBackground, RuntimeID: "runtime_managed_shared"})
	base := testkit.Must(s.GetTenantBillingSummary(tenant.ID))(t)
	r := validJobRequest(app.ID)
	bad := r
	bad.Resources.CPU = 500
	if _, err := s.CreateComputeJob(app, "actor", "too-large", bad); !errors.Is(err, ErrBillingCapExceeded) {
		t.Fatalf("capacity guard: %v", err)
	}
	job := testkit.Must(s.CreateComputeJob(app, "actor", "one", r))(t)
	repeated := testkit.Must(s.CreateComputeJob(app, "actor", "one", r))(t)
	if repeated.ID != job.ID || repeated.RequestKey != "one" || job.Status != JobQueued {
		t.Fatal("submission was not idempotent")
	}
	if _, err := s.CreateComputeJob(app, "actor", "one", bad); !errors.Is(err, ErrIdempotencyMismatch) {
		t.Fatalf("conflicting replay: %v", err)
	}
	if _, err := s.CreateComputeJob(app, "actor", "another", r); !errors.Is(err, ErrConflict) {
		t.Fatalf("parallel job admitted: %v", err)
	}
	if jobs := testkit.Must(s.ListComputeJobs(ctx, app))(t); len(jobs) != 1 {
		t.Fatalf("queued jobs: %d", len(jobs))
	}
	check := func(delta int64) {
		t.Helper()
		got := testkit.Must(s.GetTenantBillingSummary(tenant.ID))(t)
		batch, missing, err := s.GetTenantBillingSummaries(ctx, []string{tenant.ID})
		if err != nil || len(missing) > 0 || len(batch) != 1 {
			t.Fatalf("batch billing: %v missing=%v", err, missing)
		}
		if got.ManagedCommitted.CPUMilliCores != base.ManagedCommitted.CPUMilliCores+delta || got.ManagedCommitted != batch[0].ManagedCommitted || got.ManagedCommitted.StorageGibibytes != base.ManagedCommitted.StorageGibibytes {
			t.Fatalf("job reservation differs: base=%+v single=%+v batch=%+v", base.ManagedCommitted, got.ManagedCommitted, batch[0].ManagedCommitted)
		}
	}
	check(r.Resources.CPU)
	claim := func() ComputeJobClaim {
		t.Helper()
		_, err := s.db.ExecContext(ctx, `UPDATE fugue_compute_jobs SET next_check=now() WHERE id=$1`, job.ID)
		if err != nil {
			t.Fatal(err)
		}
		c := testkit.Must(s.ClaimComputeJob(ctx))(t)
		if c == nil || c.ID != job.ID {
			t.Fatal("job vanished")
		}
		return *c
	}
	first := claim()
	if !first.Dispatch || first.Inputs.SecretEnv["INPUT"] != r.SecretEnv["INPUT"] {
		t.Fatal("missing dispatch or login material")
	}
	if got := testkit.Must(s.ClaimComputeJob(ctx))(t); got != nil {
		t.Fatal("concurrent lease issued")
	}
	o := ComputeJobObservation{Status: JobStarting, PodUID: "pid"}
	testkit.NoErr(t, s.RecordComputeJob(ctx, first, o))
	held := claim()
	if held.Dispatch || held.PodUID != "pid" {
		t.Fatal("takeover can launch a second container")
	}
	if err := s.RecordComputeJob(ctx, first, o); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale observation accepted: %v", err)
	}
	o.InputsDelivered = true
	testkit.NoErr(t, s.RecordComputeJob(ctx, held, o))
	started := claim()
	if started.Inputs != nil {
		t.Fatal("job inputs survived delivery")
	}
	now := time.Now().UTC().Truncate(time.Second)
	testkit.NoErr(t, s.RecordComputeJob(ctx, started, ComputeJobObservation{Status: JobRunning, StartedAt: &now, PodUID: "pid"}))
	lost := claim()
	testkit.NoErr(t, s.RecordComputeJob(ctx, lost, ComputeJobObservation{Status: JobUnknown, PodUID: "pid"}))
	check(r.Resources.CPU)
	receipt := claim()
	badResult := ComputeJobObservation{Status: JobSucceeded, PodUID: "different", FinishedAt: &now}
	if err := s.RecordComputeJob(ctx, receipt, badResult); !errors.Is(err, ErrConflict) {
		t.Fatalf("foreign receipt accepted: %v", err)
	}
	code := 0
	end := now.Add(time.Second)
	testkit.NoErr(t, s.RecordComputeJob(ctx, receipt, ComputeJobObservation{Status: JobSucceeded, PodUID: "pid", StartedAt: &now, FinishedAt: &end, ExitCode: &code, Log: &ComputeJobLogs{Available: true, Text: "ok"}}))
	check(0)
	cleanup := claim()
	if cleanup.Dispatch || cleanup.FinishedAt == nil {
		t.Fatal("cleanup retried execution")
	}
	testkit.NoErr(t, s.CompleteComputeJobCleanup(ctx, cleanup))
	observed := testkit.Must(s.GetComputeJob(ctx, job.ID))(t)
	if observed.Status != JobSucceeded || observed.ExitCode == nil || *observed.ExitCode != 0 {
		t.Fatal("exit receipt missing")
	}
	logs := testkit.Must(s.ComputeJobLogs(ctx, observed))(t)
	if !logs.Available || logs.Text != "ok" {
		t.Fatalf("log capture failed: %+v", logs)
	}
	old := testkit.Must(s.CreateComputeJob(app, "actor", "one", r))(t)
	if old.ID != job.ID || old.Status != JobSucceeded {
		t.Fatal("completed work replayed")
	}
	job = testkit.Must(s.CreateComputeJob(app, "actor", "two", r))(t)
	t.Setenv("FUGUE_DATA_CREDENTIAL_ENCRYPTION_KEY", "other-transient-test-key")
	unavailable := claim()
	if !unavailable.InputsUnavailable || unavailable.Inputs != nil || !unavailable.Dispatch {
		t.Fatal("lost claim or exposed variables after key rotation")
	}
	testkit.NoErr(t, s.RecordComputeJob(ctx, unavailable, ComputeJobObservation{Status: JobFailed, Reason: "LaunchInputsUnavailable", FinishedAt: &end}))
	check(0)
}
