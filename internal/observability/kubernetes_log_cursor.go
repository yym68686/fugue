package observability

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var errIncompleteKubernetesLogRecord = errors.New("incomplete Kubernetes log record")

type kubernetesLogCursor struct {
	Time                    time.Time
	Boundary                map[[32]byte]int
	Visited                 time.Time
	FirstObserved           time.Time
	LastRead                time.Time
	DrainedThrough          time.Time
	Complete                bool
	NextAttempt             time.Time
	Failures                uint32
	SourceUnavailable       bool
	PendingAt               time.Time
	RecoveringRotation      bool
	RecoveryBoundary        map[[32]byte]int
	RecoveryUnproven        bool
	RetentionGapSince       time.Time
	RetentionGapThrough     time.Time
	RotationGapBoundary     time.Time
	RotationGapUpperBound   time.Time
	LastRotationGapWarnedAt time.Time
}

func logTargetFinishedAt(t kubernetesLogTarget) time.Time {
	for _, s := range kubernetesLogContainerStatuses(t.pod) {
		if s.Name != t.container {
			continue
		}
		state := s.State
		if t.previous {
			state = s.LastTerminationState
		}
		if state.Terminated != nil {
			return state.Terminated.FinishedAt.Time
		}
	}
	return time.Time{}
}

func logTargetKey(t kubernetesLogTarget) string {
	identity := string(t.pod.UID)
	for _, s := range kubernetesLogContainerStatuses(t.pod) {
		if s.Name != t.container {
			continue
		}
		id := s.ContainerID
		if t.previous && s.LastTerminationState.Terminated != nil {
			id = s.LastTerminationState.Terminated.ContainerID
		}
		if id != "" {
			identity += "/" + id
		} else {
			restart := int(s.RestartCount)
			if t.previous {
				restart--
			}
			identity += "/restart-" + strconv.Itoa(restart)
		}
		break
	}
	return t.pod.Namespace + "/" + t.pod.Name + "/" + t.container + "/" + identity
}

// Read oldest outstanding records, never TailLines (which discards the front
// of a busy stream). The cursor advances only after queue admission, and an
// inclusive timestamp plus boundary occurrence counts preserves equal-time
// duplicate lines without replaying the entire history on every poll.
func (c *kubernetesLogCollector) collectCursorTarget(parent context.Context, target kubernetesLogTarget, budget *atomic.Int64) (budgetBlockedWithoutProgress bool) {
	return c.collectReservedCursorTarget(parent, target, budget, nil)
}

func takeLogBudget(budget *atomic.Int64) bool {
	if budget == nil {
		return false
	}
	for left := budget.Load(); left > 0; left = budget.Load() {
		if budget.CompareAndSwap(left, left-1) {
			return true
		}
	}
	return false
}

func (c *kubernetesLogCollector) collectReservedCursorTarget(parent context.Context, target kubernetesLogTarget, budget, shared *atomic.Int64) (budgetBlockedWithoutProgress bool) {
	if parent.Err() != nil {
		return false
	}
	if budget.Load() <= 0 {
		return true
	}
	c.cycleVisited.Add(1)
	key := logTargetKey(target)
	now := c.logNow()
	c.cursorsMu.Lock()
	if c.cursors == nil {
		c.cursors = map[string]kubernetesLogCursor{}
	}
	cur, exists := c.cursors[key]
	if !exists {
		cur = c.restoreCursor(key, now)
	}
	c.retryFailedDelivery(key, &cur)
	c.cursorsMu.Unlock()
	finished := logTargetFinishedAt(target)
	if cur.Complete || now.Before(cur.NextAttempt) || (!finished.IsZero() && finished.Before(cur.Time)) {
		cur.Visited = now
		if now.Before(cur.NextAttempt) {
			c.pipeline.kubernetesLogBackoffSkips.Add(1)
		}
		if !finished.IsZero() && finished.Before(cur.Time) {
			cur.Complete = true
		}
		c.cursorsMu.Lock()
		c.cursors[key] = cur
		c.cursorsMu.Unlock()
		return
	}
	// Runtime retention is a finite bound, not permission to silently skip an
	// unbounded backlog. Make any gap visible before resetting the lower bound.
	gap := logSourceObservation{}
	if maxAge := c.pipeline.cfg.Retention; maxAge > 0 && now.Sub(cur.Time) > maxAge {
		previous := cur.Time
		cur.Time = now.Add(-maxAge)
		cur.Boundary = map[[32]byte]int{}
		cur.RecoveryBoundary, cur.RecoveryUnproven = nil, true
		if cur.DrainedThrough.Before(cur.Time) {
			// The retention floor moves on every poll during an outage.
			// Extending the same unread interval is not a new gap.
			if cur.RetentionGapThrough.IsZero() || previous.After(cur.RetentionGapThrough) {
				c.pipeline.kubernetesLogCursorGaps.Add(1)
				gap.GapEvents = 1
				cur.RetentionGapSince = previous
			}
			cur.RetentionGapThrough = cur.Time
			gap.GapReason, gap.GapLowerBound, gap.GapUpperBound = "retention_window", cur.RetentionGapSince, cur.RetentionGapThrough
		}
	}
	ticket, retryAt, allowed := c.beginLogNodeRead(target.pod.Spec.NodeName, now)
	if !allowed {
		cur.Visited = now
		if cur.PendingAt.IsZero() {
			cur.PendingAt = maxLogTime(cur.Time, cur.DrainedThrough)
		}
		c.cursorsMu.Lock()
		c.cursors[key] = cur
		c.cursorsMu.Unlock()
		c.pipeline.kubernetesLogBackoffSkips.Add(1)
		gap.Identity, gap.Node, gap.Previous = key, target.pod.Spec.NodeName, target.previous
		gap.ObservedAt, gap.CursorBefore, gap.CursorAfter = now, cur.Time, cur.Time
		gap.PendingAt, gap.DrainedThrough, gap.NextAttempt = cur.PendingAt, cur.DrainedThrough, retryAt
		gap.Outcome = "node_backoff"
		if gap.GapEvents > 0 {
			gap.Target = observeLogTarget(target)
			if ticket.Backoff.Epoch != 0 {
				gap.NodeBackoff = &ticket.Backoff
			}
		}
		c.pipeline.observeLogSource(gap)
		return
	}
	cur.LastRead = now
	c.cycleReads.Add(1)
	original := cur.Time
	observation := logSourceObservation{Identity: key, Node: target.pod.Spec.NodeName, Previous: target.previous, ObservedAt: now, CursorBefore: cur.Time, Outcome: "drained", LineLimitBytes: c.pipeline.cfg.KubernetesLogMaxLineBytes}
	readTrace := &logReadTransportTrace{}
	observation.GapEvents, observation.GapReason, observation.GapLowerBound, observation.GapUpperBound = gap.GapEvents, gap.GapReason, gap.GapLowerBound, gap.GapUpperBound
	defer func() {
		observation.CursorAfter = cur.Time
		observation.PendingAt = cur.PendingAt
		observation.NextAttempt = cur.NextAttempt
		observation.DrainedThrough = cur.DrainedThrough
		observation.RecoveryUnproven = cur.RecoveryUnproven
		observation.TotalMillis = time.Since(now).Milliseconds()
		if observation.ErrorClass != "" {
			observation.LastErrorRead = readTrace.snapshot()
		}
		if observation.ErrorClass != "" || observation.GapEvents > 0 {
			observation.Target = observeLogTarget(target)
		}
		c.pipeline.observeLogSource(observation)
	}()
	boundary := cur.Boundary
	requiredBoundary := boundary
	boundaryWitness := "cursor"
	if len(cur.RecoveryBoundary) > 0 {
		requiredBoundary = cur.RecoveryBoundary
		boundaryWitness = "checkpoint"
	}
	seen := map[[32]byte]int{}
	// An independent I/O timeout must expire before the shared cycle deadline.
	// Otherwise a hung kubelet is canceled as a scheduling deferral on every
	// poll and never opens its node circuit. Keep room to visit healthy nodes.
	share := c.pipeline.cfg.KubernetesLogPollInterval / 3
	deadline := time.Now().Add(share)
	traced := context.WithValue(parent, logReadTransportKey{}, readTrace)
	ctx, cancel := context.WithTimeout(traced, min(logStreamTimeout, share))
	defer cancel()
	// Opening response headers is not a completed read. Keep a half-open
	// node probe leased until its body (including rotation recovery) finishes,
	// and report transport failures from every stage exactly once.
	nodeReadFinished := false
	finishNodeRead := func(readErr error, stage string) bool {
		if nodeReadFinished {
			return false
		}
		nodeReadFinished = true
		if isBenignKubernetesLogReadError(readErr) {
			readErr = nil
		}
		if parent.Err() != nil {
			// A shared scheduling deadline is not evidence of node failure.
			readErr = context.Canceled
		}
		return c.finishLogNodeRead(ticket, readErr, c.logNow(), func() logNodeBackoffObservation {
			fact := logNodeBackoffObservation{
				SourceSHA256: fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(key))),
				Stage:        stage, ErrorClass: logReadErrorClass(readErr), ErrorHTTPStatus: logReadHTTPStatus(readErr),
			}
			if read := readTrace.snapshot(); read != nil {
				fact.LastReadPhase, fact.LastReadExchange = read.Phase, read.HTTPExchange
			}
			return fact
		})
	}
	defer func() { finishNodeRead(nil, "") }()
	var stream io.ReadCloser
	var scanner *bufio.Scanner
	var err error
	// A restored or interrupted replay already requires retained CRI files.
	// Do not gate it on opening an unused pod-log stream: that request would
	// immediately be closed below and can consume the entire read deadline.
	local := c.nodeReader != nil && target.pod.Spec.NodeName == c.pipeline.cfg.KubernetesLogNodeName
	if c.nodeReader != nil && !local && !c.pipeline.cfg.KubernetesLogOtherNodesViaAPI {
		// Scoped readers must not turn an unrecognized source into a proxy read.
		observation.Outcome = "source_unavailable"
		observation.ErrorClass = "rotation_identity_invalid"
		return
	}
	if !cur.RecoveringRotation && (!local || len(boundary) > 0) {
		if local {
			stream, err = c.nodeReader.openCurrent(ctx, target, c.pipeline.cfg.KubernetesLogMaxLineBytes)
		} else {
			since := metav1.NewTime(cur.Time)
			stream, err = observedLogStream(ctx, "pod_log", func(ctx context.Context) (io.ReadCloser, error) {
				return c.client.CoreV1().Pods(target.pod.Namespace).GetLogs(target.pod.Name, &corev1.PodLogOptions{Container: target.container, Timestamps: true, SinceTime: &since, Previous: target.previous}).Stream(ctx)
			})
		}
		observation.OpenMillis = c.logNow().Sub(now).Milliseconds()
		if err != nil {
			emitWarning := finishNodeRead(err, "open_error")
			observation.Outcome = "open_error"
			observation.ErrorClass = logReadErrorClass(err)
			observation.HTTPStatus = logReadHTTPStatus(err)
			if parent.Err() != nil {
				observation.Outcome = "canceled"
			}
			benign := isBenignKubernetesLogReadError(err)
			// Kubelet's terminal-state rejection does not prove that the same
			// Pod UID/restart's retained CRI files are gone. Preserve this failed
			// attempt, then try the existing fenced recovery on the next bounded
			// source turn. Never mark unavailable logs drained or reset the cursor.
			if parent.Err() == nil && apierrors.IsBadRequest(err) && strings.Contains(strings.ToLower(err.Error()), "is terminated") {
				if _, _, eligible := rotationLogDirectory(target); eligible {
					cur.RecoveringRotation = true
					if cur.PendingAt.IsZero() {
						cur.PendingAt = maxLogTime(cur.Time, cur.DrainedThrough)
					}
				}
			}
			if !benign && parent.Err() == nil {
				c.pipeline.kubernetesLogErrors.Add(1)
				if emitWarning {
					c.pipeline.recordError(fmt.Errorf("read Kubernetes cursor logs node=%s source=%s: %w", target.pod.Spec.NodeName, key, err))
				}
			}
			// Persist the newly initialized cursor even when the stream cannot be
			// opened. Without this write, the next poll recreates a fresh five-minute
			// cursor and can silently skip the interval covered by this failure.
			if (!benign || parent.Err() != nil) && cur.PendingAt.IsZero() {
				cur.PendingAt = maxLogTime(cur.Time, cur.DrainedThrough)
			}
			// Failures retain their cursor and back off independently of successful
			// catch-up reads. The node circuit additionally bounds all sibling sources.
			if parent.Err() == nil {
				c.deferLogSource(&cur)
			}
			cur.Visited = now
			c.cursorsMu.Lock()
			c.cursors[key] = cur
			c.cursorsMu.Unlock()
			return
		}
		defer stream.Close()
		scanner = bufio.NewScanner(stream)
		scanner.Split(scanKubernetesLogLine)
		// Incoming OTLP request limits are unrelated to a container log record.
		// Keep source reads independently bounded, including its CRI timestamp.
		scanner.Buffer(make([]byte, 0, min(64<<10, c.pipeline.cfg.KubernetesLogMaxLineBytes+64)), c.pipeline.cfg.KubernetesLogMaxLineBytes+64)
	}
	attrs := kubernetesLogAttributes(target.pod, target.container)
	source := "kubernetes://" + target.pod.Namespace + "/" + target.pod.Name + "/" + target.container
	n := 0
	truncated := false
	invalid := false
	rotationAttempted, rotationGap := false, false
	var rotationReplay *rotationLogReader
	var stopRecovery context.CancelFunc
	var admission logAdmissionObservation
	defer func() {
		if stopRecovery != nil {
			stopRecovery()
		}
		if rotationReplay != nil {
			observation.RotationBytes = rotationReplay.decodedBytes
			rotationReplay.Close()
		}
	}()
	readRetained := func() {
		rotationAttempted = true
		cur.RecoveringRotation = true
		if stream != nil {
			stream.Close()
		}
		var replay *rotationLogReader
		var recoveryErr error
		if local {
			replay, recoveryErr = c.nodeReader.open(ctx, target, c.pipeline.cfg.KubernetesLogMaxLineBytes)
		} else {
			var idle *time.Timer
			if share > logStreamTimeout {
				cancel()
				ctx, idle, stopRecovery = remoteRotationBudget(traced, deadline)
			}
			replay, recoveryErr = c.openRotationLogs(ctx, target, idle)
			if recoveryErr != nil && ctx.Err() != nil {
				recoveryErr = context.Cause(ctx)
			}
		}
		if recoveryErr != nil {
			observation.Outcome = "rotation_recovery_error"
			observation.ErrorClass = logReadErrorClass(recoveryErr)
			observation.HTTPStatus = logReadHTTPStatus(recoveryErr)
			if parent.Err() != nil {
				observation.Outcome = "canceled"
			}
			if parent.Err() == nil {
				emitWarning := finishNodeRead(recoveryErr, "rotation_recovery_error")
				if !isBenignKubernetesLogReadError(recoveryErr) {
					c.pipeline.kubernetesLogErrors.Add(1)
					if emitWarning {
						c.pipeline.recordError(fmt.Errorf("recover rotated Kubernetes logs node=%s source=%s: %w", target.pod.Spec.NodeName, key, recoveryErr))
					}
				}
				c.deferLogSource(&cur)
			}
			cur.PendingAt = maxLogTime(cur.Time, cur.DrainedThrough)
			invalid = true
			return
		}
		rotationReplay = replay
		observation.RotationFiles = len(replay.files)
		if !local || stream != nil || cur.RecoveryUnproven || len(cur.RecoveryBoundary) > 0 {
			c.pipeline.kubernetesLogRotationReplays.Add(1)
		}
		original = cur.Time
		boundary = make(map[[32]byte]int, len(cur.Boundary))
		for hash, count := range cur.Boundary {
			boundary[hash] = count
		}
		seen = map[[32]byte]int{}
		scanner = bufio.NewScanner(replay)
		scanner.Buffer(make([]byte, 0, min(64<<10, c.pipeline.cfg.KubernetesLogMaxLineBytes+64)), c.pipeline.cfg.KubernetesLogMaxLineBytes+64)
	}
	if scanner == nil {
		readRetained()
	}
	for !invalid {
		if ctx.Err() != nil {
			break
		}
		if !scanner.Scan() {
			// After a rotation the current file may be empty. It still
			// needs to prove the frontier before we mark the source drained.
			if local && !rotationAttempted && scanner.Err() == nil && logBoundaryMissing(requiredBoundary, seen) {
				readRetained()
				continue
			}
			break
		}
		if ctx.Err() != nil {
			break
		}
		observation.MaxLineBytes = max(observation.MaxLineBytes, len(scanner.Bytes()))
		ts, msg := splitKubernetesLogLine(scanner.Text())
		if ts.IsZero() {
			observation.Outcome = "source_unavailable"
			observation.InvalidRecord = observeInvalidLogRecord(scanner.Text(), readTrace)
			// Kubelet can return HTTP 200 with an untimestamped unavailable-log
			// message. Other invalid records do not establish runtime unavailability.
			if !cur.SourceUnavailable {
				c.pipeline.kubernetesLogCursorGaps.Add(1)
				observation.GapEvents++
				reason := "invalid_log_record"
				if observation.InvalidRecord.Class == invalidRecordRuntimeUnavailableMessage {
					reason = "runtime_log_unavailable"
				}
				observation.GapReason, observation.GapLowerBound, observation.GapUpperBound = reason, cur.Time, now
			}
			cur.SourceUnavailable = true
			cur.NextAttempt = now.Add(5 * time.Minute)
			invalid = true
			break
		}
		if ts.Before(original) {
			continue
		}
		// An inclusive read must return the cursor boundary before newer
		// records. Its absence means the API's current file lost that prefix.
		// Recover retained files before admitting any newer record.
		if ts.After(original) && logBoundaryMissing(requiredBoundary, seen) && !rotationGap {
			if _, _, eligible := rotationLogDirectory(target); eligible && !rotationAttempted {
				readRetained()
				continue
			}
			if rotationAttempted {
				// Retention may already have removed the boundary. Preserve the
				// remaining records, but never report this as complete recovery.
				rotationGap = true
				observation.Outcome = "rotation_gap"
				observation.BoundaryCheck = observeLogBoundary(boundaryWitness, "newer_record", requiredBoundary, seen)
				c.observeRotationGap(&cur, &observation, original, ts, key)
			}
		}
		hash := sha256.Sum256([]byte(msg))
		if ts.Equal(original) {
			seen[hash]++
			if seen[hash] <= boundary[hash] {
				continue
			}
		}
		if n >= int(c.pipeline.cfg.KubernetesLogTailLines) {
			observation.Outcome = "source_budget"
			truncated = true
			cur.PendingAt = ts
			break
		}
		if !takeLogBudget(budget) && !takeLogBudget(shared) {
			budgetBlockedWithoutProgress = n == 0
			observation.Outcome = "cycle_budget"
			truncated = true
			cur.PendingAt = ts
			break
		}
		delivery := c.deliveries.begin(key, ts)
		if !c.pipeline.ingestLogLineWithTransport(ctx, source, msg, attrs, ts, true, &admission, delivery, local) {
			delivery.discard()
			observation.Outcome = "queue_rejected"
			observation.LastAdmission = &admission
			budget.Add(1)
			truncated = true
			cur.PendingAt = ts
			break
		}
		cur.PendingAt = time.Time{}
		// Only an admission at or after the cursor changes its inclusive
		// boundary. Older interleaved CRI records do not end that gap's retry.
		if !ts.Before(cur.Time) {
			cur.RotationGapBoundary, cur.RotationGapUpperBound = time.Time{}, time.Time{}
		}
		n++
		observation.Lines = n
		c.pipeline.kubernetesLogLines.Add(1)
		if local {
			c.pipeline.kubernetesLogLocalLines.Add(1)
		} else {
			c.pipeline.kubernetesLogAPILines.Add(1)
		}
		if kubernetesLogPriorityMessage(msg) {
			c.pipeline.kubernetesPriorityLines.Add(1)
		}
		if ts.After(cur.Time) {
			cur.Time = ts
			cur.Boundary = map[[32]byte]int{}
		}
		// CRI stdout/stderr writes can be interleaved out of timestamp order.
		// Only records at the cursor timestamp belong to its inclusive boundary;
		// an earlier record was admitted above but cannot be found at that time
		// in the next read. Recording it there would fabricate a rotation gap.
		if ts.Equal(cur.Time) {
			cur.Boundary[hash]++
		}
	}
	if scanner != nil {
		err = scanner.Err()
	}
	// A canceled scan is not an observed EOF. Preserve the source budget
	// or idle timeout even when the transport only returns context.Canceled.
	// A full local journal may consume the rest of the read deadline.
	// That turn is already truncated with the unread record pending; it
	// neither reached EOF nor demonstrated a transport failure.
	if !truncated && ctx.Err() != nil {
		err = context.Cause(ctx)
		// An idle timeout cancels the context with a deadline cause. Only
		// the absolute turn deadline can exhaust a progressing reader. This
		// also covers short polls with no room for a separate idle timer.
		if ctx.Err() == context.DeadlineExceeded && rotationReplay != nil && !local && rotationReplay.decodedBytes > 0 {
			err = rotationFailure("rotation_time_limit", "retained log recovery reached its source budget")
		}
	}
	if err != nil && parent.Err() == nil {
		observation.Outcome = "scan_error"
		observation.ErrorClass = logReadErrorClass(err)
		observation.HTTPStatus = logReadHTTPStatus(err)
		if cur.PendingAt.IsZero() {
			cur.PendingAt = maxLogTime(cur.Time, cur.DrainedThrough)
		}
		c.pipeline.kubernetesLogErrors.Add(1)
		if finishNodeRead(err, "scan_error") {
			c.pipeline.recordError(fmt.Errorf("scan Kubernetes cursor logs node=%s source=%s: %w", target.pod.Spec.NodeName, key, err))
		}
		c.deferLogSource(&cur)
	}
	if parent.Err() != nil {
		observation.Outcome = "canceled"
		if cur.PendingAt.IsZero() {
			cur.PendingAt = maxLogTime(cur.Time, cur.DrainedThrough)
		}
	}
	if err == nil && !invalid && parent.Err() == nil {
		cur.Failures = 0
		cur.NextAttempt = time.Time{}
		if observation.Outcome == "queue_rejected" {
			// Do not repeatedly reopen the same unread record in catch-up passes.
			cur.NextAttempt = c.logNow().Add(c.pipeline.cfg.KubernetesLogPollInterval)
		}
	}
	if err == nil && !invalid && !truncated && parent.Err() == nil {
		if rotationAttempted && !rotationGap && logBoundaryMissing(requiredBoundary, seen) {
			rotationGap = true
			observation.Outcome = "rotation_gap"
			observation.BoundaryCheck = observeLogBoundary(boundaryWitness, "eof", requiredBoundary, seen)
			c.observeRotationGap(&cur, &observation, original, now, key)
		}
		cur.RecoveringRotation = false
		if rotationAttempted && !rotationGap && (!local || stream != nil || cur.RecoveryUnproven || len(cur.RecoveryBoundary) > 0) {
			observation.Outcome = "rotation_recovered"
			if cur.RecoveryUnproven {
				observation.Outcome = "checkpoint_replayed_unproven"
				c.pipeline.sourceObservationMu.Lock()
				c.pipeline.sourceCheckpoint.UnprovenReplays++
				c.pipeline.sourceObservationMu.Unlock()
			}
		}
		cur.PendingAt = time.Time{}
		cur.DrainedThrough = now
		cur.RetentionGapSince, cur.RetentionGapThrough = time.Time{}, time.Time{}
		cur.Complete = !finished.IsZero()
		cur.SourceUnavailable = false
		cur.NextAttempt = time.Time{}
	}
	if cur.Time.After(original) || !cur.RecoveringRotation {
		cur.RecoveryBoundary = nil
	}
	if !cur.RecoveringRotation {
		cur.RecoveryUnproven = false
	}
	if truncated {
		if kubernetesLogPriorityTarget(target) {
			c.pipeline.kubernetesPriorityTruncations.Add(1)
		}
	}
	cur.Visited = now
	c.cursorsMu.Lock()
	c.cursors[key] = cur
	c.cursorsMu.Unlock()
	return
}

// A successful non-following kubelet response can end in the middle of a CRI
// write. ScanLines would admit that final fragment at EOF and remember its hash
// as a complete boundary, which cannot match the later completed record. Keep
// the inclusive position and the normal read-error evidence instead. Kubelet's
// untimestamped unavailable message still reaches the existing diagnostic path.
func scanKubernetesLogLine(data []byte, atEOF bool) (int, []byte, error) {
	if atEOF && len(data) > 0 && bytes.IndexByte(data, '\n') < 0 {
		if timestamp, _ := splitKubernetesLogLine(string(data)); !timestamp.IsZero() {
			return 0, nil, errIncompleteKubernetesLogRecord
		}
	}
	return bufio.ScanLines(data, atEOF)
}

// Preserve one missing-boundary event across queue/budget/transport retries.
// The unread cursor never advances here. A widening unproven interval updates
// its bounds without fabricating another loss event for the same boundary.
func (c *kubernetesLogCollector) observeRotationGap(cur *kubernetesLogCursor, observation *logSourceObservation, lower, upper time.Time, key string) {
	if !cur.RotationGapBoundary.Equal(lower) {
		cur.RotationGapBoundary, cur.RotationGapUpperBound = lower, upper
		c.pipeline.kubernetesLogCursorGaps.Add(1)
		observation.GapEvents++
		now := c.logNow()
		if cur.LastRotationGapWarnedAt.IsZero() || now.Sub(cur.LastRotationGapWarnedAt) >= kubernetesLogWarningRepeatInterval {
			cur.LastRotationGapWarnedAt = now
			c.pipeline.recordError(fmt.Errorf("retained Kubernetes logs no longer contain cursor boundary source=%s", key))
		}
	}
	cur.RotationGapUpperBound = maxLogTime(cur.RotationGapUpperBound, upper)
	observation.GapReason, observation.GapLowerBound, observation.GapUpperBound = "rotation_boundary_missing", lower, cur.RotationGapUpperBound
}

func logBoundaryMissing(boundary, seen map[[32]byte]int) bool {
	for hash, count := range boundary {
		if seen[hash] < count {
			return true
		}
	}
	return false
}

func logReadErrorClass(err error) string {
	var rotationFailure *rotationReadFailure
	if errors.As(err, &rotationFailure) {
		return rotationFailure.class
	}
	switch {
	case errors.Is(err, errIncompleteKubernetesLogRecord):
		return "record_incomplete"
	case errors.Is(err, bufio.ErrTooLong):
		return "line_too_long"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, io.ErrUnexpectedEOF):
		return "unexpected_eof"
	case strings.Contains(strings.ToLower(err.Error()), "http2: client connection lost"),
		strings.Contains(strings.ToLower(err.Error()), "http2: server sent goaway"),
		strings.Contains(strings.ToLower(err.Error()), "http2: response body closed"):
		return "http2_connection_lost"
	case apierrors.IsNotFound(err):
		return "not_found"
	case apierrors.IsUnauthorized(err):
		return "unauthorized"
	case apierrors.IsForbidden(err):
		return "forbidden"
	case apierrors.IsTooManyRequests(err):
		return "rate_limited"
	case apierrors.IsTimeout(err), apierrors.IsServerTimeout(err):
		return "api_timeout"
	case apierrors.IsServiceUnavailable(err):
		return "api_unavailable"
	default:
		var network net.Error
		if errors.As(err, &network) && network.Timeout() {
			return "network_timeout"
		}
		return "source_read"
	}
}

func logReadHTTPStatus(err error) int {
	var status apierrors.APIStatus
	if errors.As(err, &status) {
		return int(status.Status().Code)
	}
	return 0
}

func maxLogTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return b
	}
	return a
}
