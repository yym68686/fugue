package releaseguardian

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/testkit"
)

func TestProcessExecutorBindsGuardianLeaseAndCanonicalReceipt(t *testing.T) {
	configureInClusterExecutorFixture(t)
	snapshot := processSnapshot(t)
	verified := processResult(t, "verified", "forward-verified")
	binary := writeExecutorFixture(t, "execute", snapshot.Record.RecordDigest, verified)
	executor, err := NewProcessExecutor(binary, "pod-uid")
	mustNoErr(t, err)
	receipt, err := executor.Rollout(context.Background(), snapshot)
	testkit.Requiref(t, !(err != nil || receipt.Status != "verified" || receipt.RecordDigest != snapshot.Record.RecordDigest || receipt.ReceiptDigest != verified.ReceiptDigest), "rollout receipt=%+v err=%v", receipt, err)

	noWrite := processResult(t, "failed-no-write", "forward-apply-rejected-before-commit")
	noWrite.FailureClass, noWrite.FailureDetail = "forward_apply", "Front still serves active connections"
	noWrite = resealProcessResult(t, noWrite)
	binary = writeExecutorFixture(t, "execute", snapshot.Record.RecordDigest, noWrite)
	executor, err = NewProcessExecutor(binary, "pod-uid")
	mustNoErr(t, err)
	receipt, err = executor.Rollout(context.Background(), snapshot)
	testkit.Requiref(t, !(err != nil || receipt.Status != "failed-no-write" || receipt.FailureCode != noWrite.FailureClass ||
		receipt.Reason != noWrite.Reason+": "+noWrite.FailureDetail || receipt.ReceiptDigest != noWrite.ReceiptDigest), "known no-write result was lost or reported as success: receipt=%+v err=%v", receipt, err)

	compensated := processResult(t, "compensated", "continuous-health-threshold-lkg-restored")
	binary = writeExecutorFixture(t, "restore-monitor", snapshot.Record.RecordDigest, compensated)
	executor, err = NewProcessExecutor(binary, "pod-uid")
	mustNoErr(t, err)
	receipt, err = executor.Rollback(context.Background(), snapshot)
	testkit.Requiref(t, !(err != nil || receipt.Status != "compensated" || receipt.RecordDigest != snapshot.Record.LKGRecordDigest), "rollback receipt=%+v err=%v", receipt, err)

	repaired := processResult(t, "verified", "continuous-stable-forward-repaired")
	binary = writeExecutorFixture(t, "repair-monitor", snapshot.Record.RecordDigest, repaired)
	executor, err = NewProcessExecutor(binary, "pod-uid")
	mustNoErr(t, err)
	receipt, err = executor.Repair(context.Background(), snapshot)
	testkit.Requiref(t, !(err != nil || receipt.Status != "verified" || receipt.RecordDigest != snapshot.Record.RecordDigest), "repair receipt=%+v err=%v", receipt, err)

	compensatedRepair := processResult(t, "compensated", "continuous-repair-forward-unhealthy-lkg-restored")
	binary = writeExecutorFixture(t, "repair-monitor", snapshot.Record.RecordDigest, compensatedRepair)
	executor, err = NewProcessExecutor(binary, "pod-uid")
	mustNoErr(t, err)
	receipt, err = executor.Repair(context.Background(), snapshot)
	testkit.Requiref(t, !(err != nil || receipt.Status != "compensated" || receipt.RecordDigest != snapshot.Record.LKGRecordDigest), "compensated repair receipt=%+v err=%v", receipt, err)

	degradedLKG := processResult(t, "recovery-required", "continuous-repair-lkg-unproven")
	degradedLKG.LKGApplyCount = 1
	degradedLKG.FailureDetail = "LKG route health: public canary failed"
	degradedLKG = resealProcessResult(t, degradedLKG)
	binary = writeExecutorFixture(t, "repair-monitor", snapshot.Record.RecordDigest, degradedLKG)
	executor, err = NewProcessExecutor(binary, "pod-uid")
	mustNoErr(t, err)
	receipt, err = executor.Repair(context.Background(), snapshot)
	testkit.Requiref(t, !(err != nil || receipt.Status != "recovery-required" || receipt.RecordDigest != snapshot.Record.LKGRecordDigest ||
		receipt.Reason != "continuous-repair-lkg-unproven: LKG route health: public canary failed"), "degraded LKG receipt=%+v err=%v", receipt, err)
}

func TestProcessExecutorRejectsACompensatedRepairWithUnprovenTerminalMetadata(t *testing.T) {
	configureInClusterExecutorFixture(t)
	snapshot := processSnapshot(t)
	result := processResult(t, "compensated", "continuous-repair-forward-unhealthy-lkg-restored")
	raw, err := declarativerelease.CanonicalJSON(result)
	mustNoErr(t, err)
	path := filepath.Join(t.TempDir(), "executor")
	script := fmt.Sprintf("#!/bin/sh\nset -eu\nprintf '%%s\\n' %q\nexit 1\n", string(raw))
	mustNoErr(t, os.WriteFile(path, []byte(script), 0o700))
	executor, err := NewProcessExecutor(path, "pod-uid")
	mustNoErr(t, err)
	if _, err := executor.Repair(context.Background(), snapshot); err == nil || !strings.Contains(err.Error(), "terminal metadata is unproven") {
		t.Fatalf("failed repair metadata transaction was accepted: %v", err)
	}
}

func TestProcessExecutorFailsClosedOnMissingReceipt(t *testing.T) {
	configureInClusterExecutorFixture(t)
	snapshot := processSnapshot(t)
	path := filepath.Join(t.TempDir(), "executor")
	mustNoErr(t, os.WriteFile(path, []byte("#!/bin/sh\nexit 1\n"), 0o700))
	executor, err := NewProcessExecutor(path, "pod-uid")
	mustNoErr(t, err)
	if _, err := executor.Rollout(context.Background(), snapshot); err == nil || !strings.Contains(err.Error(), "result is unknown") {
		t.Fatalf("unknown child result was accepted: %v", err)
	}
}

func TestProcessExecutorRejectsVerifiedRolloutWithUnprovenMonitor(t *testing.T) {
	configureInClusterExecutorFixture(t)
	snapshot := processSnapshot(t)
	result := processResult(t, "verified", "forward-verified")
	raw, err := declarativerelease.CanonicalJSON(result)
	mustNoErr(t, err)
	path := filepath.Join(t.TempDir(), "executor")
	script := fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' %q\nprintf 'monitor activation failed\\n' >&2\nexit 1\n", string(raw))
	mustNoErr(t, os.WriteFile(path, []byte(script), 0o700))
	executor, err := NewProcessExecutor(path, "pod-uid")
	mustNoErr(t, err)
	if _, err := executor.Rollout(t.Context(), snapshot); err == nil || !strings.Contains(err.Error(), "monitor activation failed") {
		t.Fatalf("workload receipt was mistaken for stable metadata: %v", err)
	}
}

func TestProcessExecutorRetainsTimeWindowNoWriteReceiptOnNonzeroExit(t *testing.T) {
	configureInClusterExecutorFixture(t)
	snapshot := processSnapshot(t)
	result := processResult(t, "failed-no-write", "execution-plan-time-window-rejected")
	raw, err := declarativerelease.CanonicalJSON(result)
	mustNoErr(t, err)
	path := filepath.Join(t.TempDir(), "executor")
	script := fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' %q\nexit 1\n", string(raw))
	mustNoErr(t, os.WriteFile(path, []byte(script), 0o700))
	executor, err := NewProcessExecutor(path, "pod-uid")
	mustNoErr(t, err)
	receipt, err := executor.Rollout(context.Background(), snapshot)
	testkit.Requiref(t, !(err != nil || receipt.Status != "failed-no-write" || receipt.ReceiptDigest != result.ReceiptDigest || receipt.RecordDigest != snapshot.Record.RecordDigest), "time-window rejection became unknown: receipt=%+v err=%v", receipt, err)
}

func TestProcessExecutorPreservesStructuredFailureWithGenericStderr(t *testing.T) {
	configureInClusterExecutorFixture(t)
	snapshot := processSnapshot(t)
	result := processResult(t, "failed-no-write", "forward-apply-rejected-before-commit")
	result.FailureClass = "forward_apply"
	result.FailureDetail = `read required Secret metadata "platform-tls": forbidden`
	result = resealProcessResult(t, result)
	raw, err := declarativerelease.CanonicalJSON(result)
	mustNoErr(t, err)
	path := filepath.Join(t.TempDir(), "executor")
	script := fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' %q\nprintf 'component release failed\\n' >&2\nexit 1\n", string(raw))
	mustNoErr(t, os.WriteFile(path, []byte(script), 0o700))
	executor, err := NewProcessExecutor(path, "pod-uid")
	mustNoErr(t, err)
	_, err = executor.Rollout(context.Background(), snapshot)
	var failure *ExecutionFailureError
	testkit.Requiref(t, !(!errors.As(err, &failure) || failure.Code != result.FailureClass ||
		!strings.Contains(failure.Error(), result.FailureDetail) || !strings.Contains(failure.Error(), result.Reason)), "structured failure was lost behind process stderr: %v", err)
}

func TestProcessExecutorAllowsCancelledChildToEmitTerminalReceipt(t *testing.T) {
	configureInClusterExecutorFixture(t)
	snapshot := processSnapshot(t)
	result := processResult(t, "recovery-required", "terminated-before-write")
	raw, err := declarativerelease.CanonicalJSON(result)
	mustNoErr(t, err)
	directory := t.TempDir()
	started := filepath.Join(directory, "started")
	binary := filepath.Join(directory, "executor")
	script := fmt.Sprintf("#!/bin/sh\nset -eu\ntrap %q TERM\n: > %q\nwhile :; do :; done\n", "printf '%s\\n' '"+string(raw)+"'; exit 1", started)
	mustNoErr(t, os.WriteFile(binary, []byte(script), 0o700))
	executor, err := NewProcessExecutor(binary, "pod-uid")
	mustNoErr(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct {
		receipt ExecutionReceipt
		err     error
	}, 1)
	finished := make(chan struct{})
	defer func() {
		cancel()
		<-finished
	}()
	go func() {
		defer close(finished)
		receipt, runErr := executor.Rollout(ctx, snapshot)
		done <- struct {
			receipt ExecutionReceipt
			err     error
		}{receipt: receipt, err: runErr}
	}()
	startDeadline := time.NewTimer(15 * time.Second)
	defer startDeadline.Stop()
	probe := time.NewTicker(10 * time.Millisecond)
	defer probe.Stop()
	for {
		if _, err := os.Stat(started); err == nil {
			break
		}
		select {
		case got := <-done:
			t.Fatalf("executor finished before its TERM trap was ready: receipt=%+v err=%v", got.receipt, got.err)
		case <-startDeadline.C:
			t.Fatal("executor fixture did not start")
		case <-probe.C:
		}
	}
	cancel()
	select {
	case got := <-done:
		if got.err != nil || got.receipt.Status != "recovery-required" || got.receipt.ReceiptDigest != result.ReceiptDigest {
			t.Fatalf("receipt=%+v err=%v", got.receipt, got.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancelled child did not finalize within its grace period")
	}
}

func TestProcessExecutorFailsClosedWithoutInClusterKubeconfigMaterial(t *testing.T) {
	t.Setenv("KUBECONFIG", "")
	t.Setenv("KUBERNETES_SERVICE_HOST", "not-an-ip")
	t.Setenv("KUBERNETES_SERVICE_PORT_HTTPS", "443")
	snapshot := processSnapshot(t)
	binary := writeExecutorFixture(t, "execute", snapshot.Record.RecordDigest, processResult(t, "verified", "forward-verified"))
	executor, err := NewProcessExecutor(binary, "pod-uid")
	mustNoErr(t, err)
	if _, err := executor.Rollout(context.Background(), snapshot); err == nil || !strings.Contains(err.Error(), "host is invalid") {
		t.Fatalf("invalid in-cluster identity was accepted: %v", err)
	}
}

func TestWriteInClusterKubeconfigUsesAProtectedTokenFileReference(t *testing.T) {
	directory := t.TempDir()
	caPath := filepath.Join(directory, "ca.crt")
	tokenPath := filepath.Join(directory, "token")
	mustNoErr(t, os.WriteFile(caPath, []byte("test-ca\n"), 0o600))
	const token = "test-service-account-token"
	mustNoErr(t, os.WriteFile(tokenPath, []byte(token+"\n"), 0o600))
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.43.0.1")
	t.Setenv("KUBERNETES_SERVICE_PORT_HTTPS", "443")
	path, err := writeInClusterKubeconfig(directory, caPath, tokenPath)
	mustNoErr(t, err)
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("kubeconfig mode=%v err=%v", info.Mode().Perm(), err)
	}
	raw, err := os.ReadFile(path)
	mustNoErr(t, err)
	testkit.Requiref(t, !(!strings.Contains(string(raw), "tokenFile: "+tokenPath) || strings.Contains(string(raw), token)), "kubeconfig did not preserve token-file-only authentication: %q", raw)
}

func processSnapshot(t *testing.T) Snapshot {
	t.Helper()
	key := Key{Component: "edge-control-de", Group: "de"}
	record, err := NewReleaseRecord(key, testSHA, testDigest, testDigest, otherDigest, testDigest)
	mustNoErr(t, err)
	files := map[string][]byte{}
	for _, name := range executionFileNames {
		files[name] = []byte("{}")
	}
	monitor, _, _, _ := guardianStableFixture(t, key, time.Now().UTC())
	return Snapshot{
		Key: key, Record: record,
		Bundle:             ExecutionBundle{Prepared: declarativerelease.ExecutionPlan{Component: key.Component, ConfigSHA: testSHA}, Files: files},
		CurrentMonitorData: monitor, LKGMonitorRecordDigest: testDigest,
	}
}

func processResult(t *testing.T, status, reason string) declarativerelease.ExecutionResult {
	t.Helper()
	result := declarativerelease.ExecutionResult{
		APIVersion: declarativerelease.ExecutionPlanAPIVersion, Kind: declarativerelease.ExecutionResultKind,
		Component: "edge-control-de", ConfigSHA: testSHA, ExecutionPlanDigest: testDigest,
		Status: status, Reason: reason,
	}
	raw, err := declarativerelease.CanonicalJSON(result)
	mustNoErr(t, err)
	result.ReceiptDigest = digest(raw)
	return result
}

func resealProcessResult(t *testing.T, result declarativerelease.ExecutionResult) declarativerelease.ExecutionResult {
	t.Helper()
	result.ReceiptDigest = ""
	raw, err := declarativerelease.CanonicalJSON(result)
	mustNoErr(t, err)
	result.ReceiptDigest = digest(raw)
	return result
}

func writeExecutorFixture(t *testing.T, operation, recordDigest string, result declarativerelease.ExecutionResult) string {
	t.Helper()
	raw, err := declarativerelease.CanonicalJSON(result)
	mustNoErr(t, err)
	path := filepath.Join(t.TempDir(), "executor")
	expectedFiles := len(executionFileNames)
	if operation == "repair-monitor" {
		expectedFiles = 7
	}
	extraArgument := "test $# = 2"
	if operation == "restore-monitor" || operation == "repair-monitor" {
		extraArgument = fmt.Sprintf("test $# = 3\ntest \"$3\" = %q", processSnapshot(t).LKGMonitorRecordDigest)
	}
	script := fmt.Sprintf("#!/bin/sh\nset -eu\ntest \"$1\" = %q\n%s\ntest \"$FUGUE_COMPONENT_LEASE_OWNER\" = guardian\ntest \"$FUGUE_RELEASE_GUARDIAN_POD_UID\" = pod-uid\ntest \"$FUGUE_RELEASE_GUARDIAN_RECORD_DIGEST\" = %q\ntest -n \"$FUGUE_RELEASE_TRUSTED_CURRENT_ARTIFACT\"\ntest -f \"$KUBECONFIG\"\ntest \"${KUBECONFIG%%/*}\" != \"$2\"\ntest \"$(find \"$2\" -mindepth 1 -maxdepth 1 -type f | wc -l | tr -d ' ')\" = %d\ngrep -F \"tokenFile: $FUGUE_TEST_TOKEN_FILE\" \"$KUBECONFIG\" >/dev/null\n! grep -F \"$FUGUE_TEST_TOKEN_VALUE\" \"$KUBECONFIG\" >/dev/null\nprintf '%%s\\n' %q\n", operation, extraArgument, recordDigest, expectedFiles, string(raw))
	mustNoErr(t, os.WriteFile(path, []byte(script), 0o700))
	return path
}

func configureInClusterExecutorFixture(t *testing.T) {
	t.Helper()
	directory := t.TempDir()
	caPath := filepath.Join(directory, "ca.crt")
	tokenPath := filepath.Join(directory, "token")
	mustNoErr(t, os.WriteFile(caPath, []byte("test-ca\n"), 0o600))
	const token = "test-service-account-token"
	mustNoErr(t, os.WriteFile(tokenPath, []byte(token+"\n"), 0o600))
	t.Setenv("KUBECONFIG", "")
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.43.0.1")
	t.Setenv("KUBERNETES_SERVICE_PORT_HTTPS", "443")
	t.Setenv("FUGUE_TEST_TOKEN_FILE", tokenPath)
	t.Setenv("FUGUE_TEST_TOKEN_VALUE", token)
	oldCA, oldToken := serviceAccountCAPath, serviceAccountTokenPath
	serviceAccountCAPath, serviceAccountTokenPath = caPath, tokenPath
	t.Cleanup(func() {
		serviceAccountCAPath, serviceAccountTokenPath = oldCA, oldToken
	})
}

func TestProcessExecutorCommittedAdoptionRequiresSuccessfulMetadataAndChildBudget(t *testing.T) {
	configureInClusterExecutorFixture(t)
	t.Setenv("GOMEMLIMIT", "256MiB")
	t.Setenv("FUGUE_RELEASE_EXECUTOR_GOMEMLIMIT", "96MiB")
	snapshot := processSnapshot(t)
	healthy := interruptedCommitSnapshot(t, time.Now().UTC())
	snapshot.Managed = true
	snapshot.Desired = DesiredRelease{Component: snapshot.Key.Component, Group: snapshot.Key.Group, RecordDigest: snapshot.Record.RecordDigest}
	snapshot.CurrentRecordDigest = otherDigest
	snapshot.LastSuccessfulLKG = otherDigest
	snapshot.Health = healthy.Health
	snapshot.Bundle.Release = healthy.Bundle.Release
	snapshot.Bundle.Release.ComponentID = snapshot.Key.Component
	snapshot.Bundle.Release.Delivery.Group = snapshot.Key.Group
	state := *healthy.PreviousStatus
	state.Component = snapshot.Key.Component
	state.Group = snapshot.Key.Group
	state.TargetRecordDigest = snapshot.Record.RecordDigest
	snapshot.PreviousStatus = &state
	result := processResult(t, "verified", "committed-authority-reconciled-after-executor-failure")
	for _, failure := range []bool{false, true} {
		binary := writeExecutorFixture(t, "adopt-committed-monitor", snapshot.Record.RecordDigest, result)
		raw, _ := os.ReadFile(binary)
		raw = []byte(strings.Replace(string(raw), "set -eu\n", "set -eu\ntest \"$GOMEMLIMIT\" = 96MiB\n", 1))
		if failure {
			raw = append(raw, []byte("exit 1\n")...)
		}
		mustNoErr(t, os.WriteFile(binary, raw, 0700))
		executor, _ := NewProcessExecutor(binary, "pod-uid")
		receipt, err := executor.AdoptCommitted(context.Background(), snapshot)
		if failure {
			testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "metadata is unproven")), "failed metadata accepted: %v", err)
		} else if err != nil || receipt.Status != "verified" {
			t.Fatalf("adoption failed: %v", err)
		}
	}
	testkit.Require(t, os.Getenv("GOMEMLIMIT") == "256MiB", "child budget changed parent")
}
