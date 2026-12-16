package sourceimport

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"
)

// ErrBuilderCapacityPending permits a managed import to release its worker.
// Only the initial placement can yield without losing a previous job's retry
// state or restarting work after a cancellation.
var ErrBuilderCapacityPending = errors.New("waiting for builder capacity")

const (
	defaultBuilderJobMaxAttempts = 2
	oomBuilderJobMaxAttempts     = 4
)

type builderJobAttempt struct {
	Number              int
	OOMRetryCount       int
	EphemeralRetryCount int
	MinimumMemoryBytes  int64
}

var retriableBuilderFailureSignals = []string{
	"unexpected eof",
	"tls handshake timeout",
	"net/http: tls handshake timeout",
	"i/o timeout",
	"context deadline exceeded",
	"connection reset by peer",
	"connection refused",
	"no route to host",
	"temporary failure in name resolution",
	"server closed idle connection",
	"http2: client connection lost",
	"transport is closing",
	"timeout awaiting response headers",
	"too many requests",
	"service unavailable",
	"gateway timeout",
	"signal: killed",
	"resource temporarily unavailable",
	"no space left on device",
	"ephemeral-storage",
	"disk-pressure",
	"diskpressure",
	"evicted",
	"oomkilled",
	"out of memory",
}

func runBuilderJobWithRetry(ctx context.Context, kind, jobName, imageRef string, logger *log.Logger, run func(context.Context, builderJobAttempt) error) error {
	logger = effectiveBuilderLogger(logger)
	if run == nil {
		return fmt.Errorf("builder job runner is nil")
	}
	if reuse, _ := ctx.Value(artifactReuseKey{}).(artifactReuse); reuse != nil {
		if configuration := builderArtifactConfiguration(ctx, kind); configuration != "" {
			return reuse(ctx, configuration, imageRef, func() error {
				return executeBuilderJob(ctx, kind, jobName, imageRef, logger, run)
			})
		}
	}
	return executeBuilderJob(ctx, kind, jobName, imageRef, logger, run)
}

func executeBuilderJob(ctx context.Context, kind, jobName, imageRef string, logger *log.Logger, run func(context.Context, builderJobAttempt) error) error {
	if err := recordBuildArtifact(ctx, jobName, imageRef, false); err != nil {
		return fmt.Errorf("register build artifact: %w", err)
	}
	var lastErr error
	oomRetryCount := 0
	ephemeralRetryCount := 0
	minimumMemoryBytes := int64(0)
	for attempt := 1; attempt <= oomBuilderJobMaxAttempts; attempt++ {
		if ctx.Err() != nil {
			break
		}
		started := time.Now().UTC()
		currentAttempt := builderJobAttempt{
			Number:              attempt,
			OOMRetryCount:       oomRetryCount,
			EphemeralRetryCount: ephemeralRetryCount,
			MinimumMemoryBytes:  minimumMemoryBytes,
		}
		err := run(ctx, currentAttempt)
		if persistErr := recordBuilderOOM(ctx, jobName, attempt, err); persistErr != nil {
			recordBuilderAttempt(ctx, jobName, currentAttempt, started, err)
			return errors.Join(err, persistErr)
		}
		err = classifyExhaustedBuilderPolicy(ctx, currentAttempt, err)
		recordBuilderAttempt(ctx, jobName, currentAttempt, started, err)
		if err == nil {
			if err := recordBuildArtifact(ctx, jobName, imageRef, true); err != nil {
				return fmt.Errorf("commit build artifact receipt: %w", err)
			}
			return nil
		}
		var placement *builderPlacementError
		if attempt == 1 && ctx.Err() == nil && errors.As(err, &placement) && placement.capacityPending {
			return fmt.Errorf("%w: %w", ErrBuilderCapacityPending, err)
		}
		lastErr = err

		retriable, signal := shouldRetryBuilderJobFailure(err)
		oomFailure := isBuilderOOMFailure(err, signal)
		ephemeralFailure := isBuilderEphemeralStorageFailure(err, signal)
		maxAttempts := defaultBuilderJobMaxAttempts
		if oomFailure || oomRetryCount > 0 || ephemeralFailure || ephemeralRetryCount > 0 {
			maxAttempts = oomBuilderJobMaxAttempts
		}
		logger.Printf(
			"builder job attempt failed kind=%s name=%s image=%s attempt=%d/%d retriable=%t signal=%s err=%v",
			strings.TrimSpace(kind),
			strings.TrimSpace(jobName),
			strings.TrimSpace(imageRef),
			attempt,
			maxAttempts,
			retriable,
			strings.TrimSpace(signal),
			err,
		)
		if !retriable || attempt >= maxAttempts {
			break
		}
		if oomFailure {
			oomRetryCount++
			var actual *builderAttemptFailure
			if errors.As(err, &actual) && actual.profile == builderWorkloadProfileHeavy {
				previous := parseBuilderBytes(actual.policy.Heavy.Resources.Limits["memory"])
				var floorErr error
				minimumMemoryBytes, floorErr = builderMemoryAfterOOM(previous)
				if floorErr != nil {
					return errors.Join(err, floorErr)
				}
			}
		}
		if ephemeralFailure {
			ephemeralRetryCount++
		}

		delay := builderRetryBackoff(attempt)
		logger.Printf(
			"builder job retry scheduled kind=%s name=%s image=%s next_attempt=%d/%d after=%s",
			strings.TrimSpace(kind),
			strings.TrimSpace(jobName),
			strings.TrimSpace(imageRef),
			attempt+1,
			maxAttempts,
			delay,
		)

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return lastErr
		case <-timer.C:
		}
	}
	if lastErr != nil {
		return lastErr
	}
	return context.Cause(ctx)
}

func isBuilderOOMFailure(err error, signal string) bool {
	message := strings.ToLower(strings.TrimSpace(signal))
	if err != nil {
		message += " " + strings.ToLower(err.Error())
	}
	return strings.Contains(message, "oomkilled") || strings.Contains(message, "out of memory")
}

func isBuilderEphemeralStorageFailure(err error, signal string) bool {
	message := strings.ToLower(strings.TrimSpace(signal))
	if err != nil {
		message += " " + strings.ToLower(err.Error())
	}
	return strings.Contains(message, "ephemeral-storage") ||
		strings.Contains(message, "ephemeral local storage") ||
		strings.Contains(message, "no space left on device")
}

func shouldRetryBuilderJobFailure(err error) (bool, string) {
	if err == nil {
		return false, ""
	}
	var exhausted *BuilderResourceFailure
	var admission *BuilderMemoryAdmissionError
	if errors.As(err, &admission) {
		return false, "builder_memory_not_increased"
	}
	if errors.As(err, &exhausted) {
		return false, exhausted.Code()
	}
	var placement *builderPlacementError
	if errors.As(err, &placement) {
		// Placement already waited through its bounded selection window. A
		// second job attempt must not restart that wait or escalate resources.
		return false, "builder_placement_unavailable"
	}
	message := strings.ToLower(strings.TrimSpace(err.Error()))
	if isEmptyKubectlGetJobExitStatusOne(message) {
		return true, "kubectl get job exit status 1"
	}
	for _, signal := range retriableBuilderFailureSignals {
		if strings.Contains(message, signal) {
			return true, signal
		}
	}
	return false, ""
}

func builderRetryBackoff(attempt int) time.Duration {
	if attempt <= 1 {
		return 5 * time.Second
	}
	return time.Duration(attempt*attempt) * 5 * time.Second
}
