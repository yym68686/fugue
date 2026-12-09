package sourceimport

import (
	"context"
	"errors"
	"fugue/internal/testkit"
	"reflect"
	"strings"
	"testing"
)

func TestRunBuilderJobWithRetryRetriesTransientFailures(t *testing.T) {
	t.Parallel()

	attempts := 0
	err := runBuilderJobWithRetry(context.Background(), "dockerfile", "build-demo", "registry.example/demo:upload-abc123", nil, func(context.Context, builderJobAttempt) error {
		attempts++
		if attempts == 1 {
			return errors.New("kaniko job build-demo: pod build-demo-abc container kaniko failed: Error: exit_code=1\npod build-demo-abc container kaniko log tail: error building image: failed to get filesystem from image: unexpected EOF")
		}
		return nil
	})
	mustNoErr(t, err)
	testkit.Requiref(t, attempts == 2, "expected two attempts, got %d", attempts)
}

func TestRunBuilderJobWithRetryEscalatesEphemeralFailures(t *testing.T) {
	t.Parallel()

	attempts := []builderJobAttempt{}
	err := runBuilderJobWithRetry(context.Background(), "dockerfile", "build-demo", "registry.example/demo:upload-abc123", nil, func(_ context.Context, attempt builderJobAttempt) error {
		attempts = append(attempts, attempt)
		if len(attempts) < 2 {
			return errors.New("kaniko job build-demo: pod build-demo-abc on node node-a failed: Evicted: Pod ephemeral local storage usage exceeds the total limit of containers 8Gi")
		}
		return nil
	})
	mustNoErr(t, err)
	got := []int{attempts[0].EphemeralRetryCount, attempts[1].EphemeralRetryCount}
	if want := []int{0, 1}; !reflect.DeepEqual(got, want) {
		t.Fatalf("ephemeral retry counts = %v, want %v; attempts=%+v", got, want, attempts)
	}
}

func TestRunBuilderJobWithRetryRecoversHeapFailureAfterTraceback(t *testing.T) {
	t.Parallel()

	var attempts []builderJobAttempt
	var recordedOOM []BuilderOOMObservation
	ctx := WithBuilderOOMGuard(context.Background(), nil, func(_ context.Context, fact BuilderOOMObservation) error {
		recordedOOM = append(recordedOOM, fact)
		return nil
	})
	actual := builderPodPolicyWithAllocatedDemand(defaultBuilderPodPolicy(), builderWorkloadProfileHeavy, builderResourceDemand{MemoryBytes: 1 << 30})
	err := runBuilderJobWithRetry(ctx, "dockerfile", "synthetic-build", "registry.example/build:test", nil, func(_ context.Context, attempt builderJobAttempt) error {
		attempts = append(attempts, attempt)
		if len(attempts) == 1 {
			output := "FATAL ERROR: Reached heap limit Allocation failed - JavaScript heap out of memory\n" +
				strings.Repeat("native stack frame\n", 30) + "Aborted (core dumped)\nerror building image: exit status 134\n"
			return withBuilderAttemptFailure(errors.New(summarizeBuilderLogTail(output)), actual, builderWorkloadProfileHeavy)
		}
		return nil
	})
	testkit.Requiref(t, !(err != nil || len(attempts) != 2), "heap failure did not recover: attempts=%+v err=%v", attempts, err)
	if attempts[1].OOMRetryCount != 1 || attempts[1].MinimumMemoryBytes <= 1<<30 {
		t.Fatalf("retry did not use the existing memory escalation policy: %+v", attempts[1])
	}
	testkit.Requiref(t, len(recordedOOM) == 0, "process heap exhaustion was recorded as a confirmed Kubernetes OOM: %+v", recordedOOM)
}

func TestRunBuilderJobWithRetryDoesNotRetryPermanentFailures(t *testing.T) {
	t.Parallel()

	attempts := 0
	wantErr := errors.New("kaniko job build-demo: invalid Dockerfile: unknown instruction FROOOM")
	err := runBuilderJobWithRetry(context.Background(), "dockerfile", "build-demo", "registry.example/demo:upload-abc123", nil, func(context.Context, builderJobAttempt) error {
		attempts++
		return wantErr
	})
	testkit.Requiref(t, errors.Is(err, wantErr), "expected permanent error to be returned unchanged, got %v", err)
	testkit.Requiref(t, attempts == 1, "expected permanent error to avoid retry, got %d attempts", attempts)
}

func TestShouldRetryBuilderJobFailureSignals(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		message   string
		retriable bool
	}{
		{
			name:      "unexpected eof log tail",
			message:   "kaniko job build-demo: pod build-demo-abc container kaniko log tail: error building image: failed to get filesystem from image: unexpected EOF",
			retriable: true,
		},
		{
			name:      "evicted pod",
			message:   "pod build-demo-abc on node node-a failed: Evicted: The node was low on resource: ephemeral-storage.",
			retriable: true,
		},
		{
			name:      "oom killed container",
			message:   "pod build-demo-abc on node node-a container executor failed: OOMKilled: exit_code=137",
			retriable: true,
		},
		{
			name:      "kubectl signal killed",
			message:   "kaniko job build-demo: kubectl -n fugue-system get job build-demo -o json: signal: killed",
			retriable: true,
		},
		{
			name:      "empty kubectl get job exit status",
			message:   "kaniko job build-demo: kubectl -n fugue-system get job build-demo -o json: exit status 1",
			retriable: true,
		},
		{
			name:      "permanent kubectl get job error",
			message:   "kaniko job build-demo: kubectl -n fugue-system get job build-demo -o json: error: the server doesn't have a resource type job",
			retriable: false,
		},
		{
			name:      "dockerfile syntax",
			message:   "kaniko job build-demo: invalid Dockerfile: unknown instruction FROOOM",
			retriable: false,
		},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			retriable, _ := shouldRetryBuilderJobFailure(errors.New(tc.message))
			testkit.Requiref(t, retriable == tc.retriable, "unexpected retry decision for %q: got %t want %t", tc.message, retriable, tc.retriable)
		})
	}
}

func TestIsBuilderOOMFailure(t *testing.T) {
	t.Parallel()

	err := errors.New("pod build-demo-abc container executor failed: OOMKilled: exit_code=137")
	testkit.Require(t, isBuilderOOMFailure(err, "oomkilled"), "expected OOMKilled builder failure to trigger memory escalation")
}

func TestIsBuilderEphemeralStorageFailure(t *testing.T) {
	t.Parallel()

	err := errors.New("pod build-demo-abc failed: Evicted: Pod ephemeral local storage usage exceeds the total limit of containers 8Gi")
	testkit.Require(t, isBuilderEphemeralStorageFailure(err, "evicted"), "expected ephemeral local storage eviction to trigger storage escalation")
}
