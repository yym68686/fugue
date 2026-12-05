package api

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/runtime"
)

const (
	logStreamCursorVersion = 1
	logStreamRetryMS       = 3000
	logStreamReadBuffer    = 64 * 1024
	logStreamMaxLineBytes  = 256 * 1024
)

type logStreamTuning struct {
	PollInterval      time.Duration
	HeartbeatInterval time.Duration
}

func defaultLogStreamTuning() logStreamTuning {
	return logStreamTuning{
		PollInterval:      2 * time.Second,
		HeartbeatInterval: 15 * time.Second,
	}
}

func (t logStreamTuning) normalized() logStreamTuning {
	if t.PollInterval <= 0 {
		t.PollInterval = 2 * time.Second
	}
	if t.HeartbeatInterval <= 0 {
		t.HeartbeatInterval = 15 * time.Second
	}
	return t
}

type logStreamCursor struct {
	Version int                              `json:"v"`
	Sources map[string]logStreamCursorSource `json:"sources,omitempty"`
}

type logStreamCursorSource struct {
	Timestamp string `json:"ts,omitempty"`
	Skip      int    `json:"skip,omitempty"`
}

type logStreamResume struct {
	at   time.Time
	skip int
}

func newLogStreamCursor() logStreamCursor {
	return logStreamCursor{
		Version: logStreamCursorVersion,
		Sources: map[string]logStreamCursorSource{},
	}
}

func parseLogStreamCursor(raw string) (logStreamCursor, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return newLogStreamCursor(), nil
	}
	payload, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return logStreamCursor{}, fmt.Errorf("decode cursor: %w", err)
	}
	cursor := newLogStreamCursor()
	if err := json.Unmarshal(payload, &cursor); err != nil {
		return logStreamCursor{}, fmt.Errorf("parse cursor: %w", err)
	}
	if cursor.Version != logStreamCursorVersion {
		return logStreamCursor{}, fmt.Errorf("unsupported cursor version %d", cursor.Version)
	}
	if cursor.Sources == nil {
		cursor.Sources = map[string]logStreamCursorSource{}
	}
	return cursor, nil
}

func logStreamCursorFromRequest(r *http.Request) (logStreamCursor, error) {
	raw := strings.TrimSpace(r.URL.Query().Get("cursor"))
	if raw == "" {
		raw = strings.TrimSpace(r.Header.Get("Last-Event-ID"))
	}
	return parseLogStreamCursor(raw)
}

func (c logStreamCursor) encode() string {
	if c.Version == 0 {
		c.Version = logStreamCursorVersion
	}
	if c.Sources == nil {
		c.Sources = map[string]logStreamCursorSource{}
	}
	payload, err := json.Marshal(c)
	if err != nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(payload)
}

func (c logStreamCursor) resume(sourceID string) logStreamResume {
	state, ok := c.Sources[sourceID]
	if !ok || strings.TrimSpace(state.Timestamp) == "" {
		return logStreamResume{}
	}
	timestamp, err := time.Parse(time.RFC3339Nano, state.Timestamp)
	if err != nil {
		return logStreamResume{}
	}
	return logStreamResume{at: timestamp.UTC(), skip: state.Skip}
}

func (c *logStreamCursor) advance(sourceID string, timestamp time.Time) string {
	if c.Sources == nil {
		c.Sources = map[string]logStreamCursorSource{}
	}
	if timestamp.IsZero() {
		return c.encode()
	}
	timestamp = timestamp.UTC()
	current, ok := c.Sources[sourceID]
	if ok && current.Timestamp == timestamp.Format(time.RFC3339Nano) {
		current.Skip++
		c.Sources[sourceID] = current
		return c.encode()
	}
	c.Sources[sourceID] = logStreamCursorSource{
		Timestamp: timestamp.Format(time.RFC3339Nano),
		Skip:      1,
	}
	return c.encode()
}

type sseWriter struct {
	w       http.ResponseWriter
	flusher http.Flusher
}

func newSSEWriter(w http.ResponseWriter) (*sseWriter, error) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		return nil, fmt.Errorf("streaming is not supported by this response writer")
	}
	headers := w.Header()
	headers.Set("Content-Type", "text/event-stream")
	headers.Set("Cache-Control", "no-cache")
	headers.Set("Connection", "keep-alive")
	headers.Set("X-Accel-Buffering", "no")
	return &sseWriter{w: w, flusher: flusher}, nil
}

func (w *sseWriter) writeRetry(ms int) error {
	if _, err := fmt.Fprintf(w.w, "retry: %d\n\n", ms); err != nil {
		return err
	}
	w.flusher.Flush()
	return nil
}

func (w *sseWriter) writeEvent(event, id string, payload any) error {
	if id != "" {
		if _, err := fmt.Fprintf(w.w, "id: %s\n", id); err != nil {
			return err
		}
	}
	if event != "" {
		if _, err := fmt.Fprintf(w.w, "event: %s\n", event); err != nil {
			return err
		}
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w.w, "data: %s\n\n", body); err != nil {
		return err
	}
	w.flusher.Flush()
	return nil
}

type logStreamSourceSpec struct {
	Stream      string `json:"stream"`
	Namespace   string `json:"namespace,omitempty"`
	Component   string `json:"component,omitempty"`
	JobName     string `json:"job_name,omitempty"`
	Pod         string `json:"pod,omitempty"`
	Container   string `json:"container,omitempty"`
	Previous    bool   `json:"previous,omitempty"`
	Phase       string `json:"phase,omitempty"`
	podUID      string
	containerID string
}

func (s logStreamSourceSpec) ID() string {
	parts := []string{
		strings.TrimSpace(s.Stream),
		strings.TrimSpace(s.Component),
		strings.TrimSpace(s.JobName),
		strings.TrimSpace(s.Namespace),
		strings.TrimSpace(s.Pod),
		strings.TrimSpace(s.Container),
		fmt.Sprintf("previous=%t", s.Previous),
	}
	return strings.Join(parts, "/")
}

type logStreamLine struct {
	Source    logStreamSourceSpec
	Timestamp time.Time
	Line      string
}

type logStreamSourceDone struct {
	Source logStreamSourceSpec
	Err    error
}

type logStreamReadyEvent struct {
	Cursor string `json:"cursor"`
	Stream string `json:"stream"`
	Follow bool   `json:"follow"`
}

type buildLogStreamReadyEvent struct {
	logStreamReadyEvent
	OperationID   string `json:"operation_id"`
	BuildStrategy string `json:"build_strategy,omitempty"`
}

type runtimeLogStreamReadyEvent struct {
	logStreamReadyEvent
	Component string `json:"component"`
	Namespace string `json:"namespace"`
	Selector  string `json:"selector"`
	Container string `json:"container"`
	Previous  bool   `json:"previous,omitempty"`
}

type buildLogStreamStatusEvent struct {
	Cursor          string     `json:"cursor"`
	OperationID     string     `json:"operation_id"`
	OperationStatus string     `json:"operation_status"`
	JobName         string     `json:"job_name,omitempty"`
	Pods            []string   `json:"pods,omitempty"`
	BuildStrategy   string     `json:"build_strategy,omitempty"`
	ErrorMessage    string     `json:"error_message,omitempty"`
	ResultMessage   string     `json:"result_message,omitempty"`
	LastUpdatedAt   time.Time  `json:"last_updated_at"`
	CompletedAt     *time.Time `json:"completed_at,omitempty"`
	StartedAt       *time.Time `json:"started_at,omitempty"`
}

type runtimeLogStreamStateEvent struct {
	Cursor    string   `json:"cursor"`
	Component string   `json:"component"`
	Namespace string   `json:"namespace"`
	Selector  string   `json:"selector"`
	Container string   `json:"container"`
	Pods      []string `json:"pods,omitempty"`
	Follow    bool     `json:"follow"`
	Previous  bool     `json:"previous,omitempty"`
}

type logStreamLogEvent struct {
	Cursor    string              `json:"cursor"`
	Source    logStreamSourceSpec `json:"source"`
	Timestamp string              `json:"timestamp,omitempty"`
	Line      string              `json:"line"`
}

type logStreamHeartbeatEvent struct {
	Cursor string    `json:"cursor"`
	Time   time.Time `json:"time"`
}

type logStreamWarningEvent struct {
	Cursor  string               `json:"cursor"`
	Message string               `json:"message"`
	Source  *logStreamSourceSpec `json:"source,omitempty"`
}

type logStreamEndEvent struct {
	Cursor          string `json:"cursor"`
	Reason          string `json:"reason"`
	OperationStatus string `json:"operation_status,omitempty"`
}

type buildLogStatusState struct {
	OperationStatus string
	JobName         string
	PodsKey         string
	BuildStrategy   string
	ErrorMessage    string
	ResultMessage   string
	LastUpdatedAt   string
	CompletedAt     string
	StartedAt       string
}

func buildLogStatusStateFromOperation(op model.Operation, jobName string, pods []string) buildLogStatusState {
	return buildLogStatusState{
		OperationStatus: strings.TrimSpace(op.Status),
		JobName:         strings.TrimSpace(jobName),
		PodsKey:         strings.Join(pods, "\x00"),
		BuildStrategy:   strings.TrimSpace(buildStrategyFromOperation(op)),
		ErrorMessage:    strings.TrimSpace(op.ErrorMessage),
		ResultMessage:   strings.TrimSpace(op.ResultMessage),
		LastUpdatedAt:   op.UpdatedAt.UTC().Format(time.RFC3339Nano),
		CompletedAt:     formatOptionalTime(op.CompletedAt),
		StartedAt:       formatOptionalTime(op.StartedAt),
	}
}

func parseFollowQuery(raw string, defaultValue bool) (bool, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return defaultValue, nil
	}
	return parseBoolQuery(raw)
}

func formatOptionalTime(value *time.Time) string {
	if value == nil {
		return ""
	}
	return value.UTC().Format(time.RFC3339Nano)
}

func discoverBuildLogSources(ctx context.Context, client appLogsClient, operationID string) (string, []logStreamSourceSpec, []string, error) {
	jobName, err := latestBuilderJobName(ctx, client, "", operationID)
	if err != nil || jobName == "" {
		return jobName, nil, nil, err
	}
	pods, err := client.listPodsBySelector(ctx, "", "job-name="+jobName)
	if err != nil {
		return jobName, nil, nil, err
	}
	sortPodsByCreation(pods)
	sources := make([]logStreamSourceSpec, 0)
	for _, pod := range pods {
		for _, container := range podContainerNames(pod, true) {
			sources = append(sources, logStreamSourceSpec{
				Stream:    "build",
				JobName:   jobName,
				Pod:       pod.Metadata.Name,
				Container: container,
				Phase:     pod.Status.Phase,
			})
		}
	}
	return jobName, sources, buildLogPodNames(pods), nil
}

func discoverRuntimeLogSources(ctx context.Context, client appLogsClient, namespace, selector, component, containerName, requestedPod string, previous, currentOnly bool) ([]logStreamSourceSpec, []string, error) {
	pods, err := client.listPodsBySelector(ctx, namespace, selector)
	if err != nil {
		return nil, nil, err
	}
	sources, names := runtimeLogSourcesFromPods(pods, namespace, component, containerName, requestedPod, previous, currentOnly)
	return sources, names, nil
}

func runtimeLogSourcesFromPods(pods []kubePodInfo, namespace, component, containerName, requestedPod string, previous, currentOnly bool) ([]logStreamSourceSpec, []string) {
	sortPodsByCreation(pods)
	pods = filterPodsByName(pods, requestedPod)
	if currentOnly {
		pods = currentRuntimeLogPods(pods)
	}
	sources := make([]logStreamSourceSpec, 0, len(pods))
	for _, pod := range pods {
		identity := ""
		for _, status := range pod.Status.ContainerStatuses {
			if status.Name == containerName {
				identity = status.ContainerID
				break
			}
		}
		sources = append(sources, logStreamSourceSpec{
			Stream:      "runtime",
			Namespace:   namespace,
			Component:   component,
			Pod:         pod.Metadata.Name,
			Container:   containerName,
			Previous:    previous,
			Phase:       pod.Status.Phase,
			podUID:      pod.Metadata.UID,
			containerID: identity,
		})
	}
	return sources, runtimeLogPodNames(pods)
}

func currentRuntimeLogPods(pods []kubePodInfo) []kubePodInfo {
	if len(pods) <= 1 {
		return pods
	}

	type podGroup struct {
		key           string
		pods          []kubePodInfo
		sortTimestamp time.Time
		hasOwner      bool
	}

	groups := map[string]*podGroup{}
	hasOwnedGroup := false
	for _, pod := range pods {
		owner := ownerReferenceFromLogPod(pod)
		key := appRuntimePodGroupKey("Pod", pod.Metadata.Name)
		hasOwner := false
		if owner != nil && strings.TrimSpace(owner.Name) != "" {
			key = appRuntimePodGroupKey(owner.Kind, owner.Name)
			hasOwner = true
			hasOwnedGroup = true
		}
		group, ok := groups[key]
		if !ok {
			group = &podGroup{key: key, hasOwner: hasOwner}
			groups[key] = group
		}
		group.pods = append(group.pods, pod)
		timestamp := runtimeLogPodSortTime(pod)
		if timestamp.After(group.sortTimestamp) {
			group.sortTimestamp = timestamp
		}
	}
	if !hasOwnedGroup || len(groups) <= 1 {
		return pods
	}

	var selected *podGroup
	for _, group := range groups {
		if !group.hasOwner {
			continue
		}
		if selected == nil ||
			group.sortTimestamp.After(selected.sortTimestamp) ||
			(group.sortTimestamp.Equal(selected.sortTimestamp) && group.key < selected.key) {
			selected = group
		}
	}
	if selected == nil {
		return pods
	}
	out := append([]kubePodInfo(nil), selected.pods...)
	sortPodsByCreation(out)
	return out
}

func runtimeLogPodSortTime(pod kubePodInfo) time.Time {
	if pod.Status.StartTime != nil && !pod.Status.StartTime.IsZero() {
		return pod.Status.StartTime.UTC()
	}
	return pod.Metadata.CreationTimestamp.UTC()
}

func pruneInactiveLogSources(active map[string]context.CancelFunc, sources []logStreamSourceSpec) {
	if len(active) == 0 {
		return
	}
	desired := make(map[string]struct{}, len(sources))
	for _, source := range sources {
		desired[source.ID()] = struct{}{}
	}
	for sourceID, cancel := range active {
		if _, ok := desired[sourceID]; ok {
			continue
		}
		cancel()
		delete(active, sourceID)
	}
}

func parseTimedLogLine(raw string) (time.Time, string) {
	raw = strings.TrimRight(raw, "\r")
	parts := strings.SplitN(raw, " ", 2)
	if len(parts) != 2 {
		return time.Time{}, raw
	}
	timestamp, err := time.Parse(time.RFC3339Nano, parts[0])
	if err != nil {
		return time.Time{}, raw
	}
	return timestamp.UTC(), parts[1]
}

func isTerminalOperationStatus(status string) bool {
	status = strings.TrimSpace(strings.ToLower(status))
	return status == model.OperationStatusCompleted || status == model.OperationStatusFailed
}

func isTerminalPodPhase(phase string) bool {
	phase = strings.TrimSpace(strings.ToLower(phase))
	return phase == "succeeded" || phase == "failed"
}

func buildStreamEndReason(status string) string {
	switch strings.TrimSpace(strings.ToLower(status)) {
	case model.OperationStatusCompleted:
		return "operation_completed"
	case model.OperationStatusFailed:
		return "operation_failed"
	default:
		return "snapshot_complete"
	}
}

func pumpLogSource(ctx context.Context, client appLogsClient, source logStreamSourceSpec, follow bool, tailLines int, resume logStreamResume, lines chan<- logStreamLine, done chan<- logStreamSourceDone) {
	err := readLogSource(ctx, client, source, follow, tailLines, resume, func(line logStreamLine) bool {
		select {
		case lines <- line:
			return true
		case <-ctx.Done():
			return false
		}
	})
	select {
	case done <- logStreamSourceDone{Source: source, Err: err}:
	case <-ctx.Done():
	}
}

func readLogSource(ctx context.Context, client appLogsClient, source logStreamSourceSpec, follow bool, tailLines int, resume logStreamResume, yield func(logStreamLine) bool) error {
	options := kubeLogOptions{
		Container:  source.Container,
		TailLines:  tailLines,
		Previous:   source.Previous,
		Follow:     follow,
		Timestamps: true,
	}
	cursorTimestamp, skipCount := resume.at, resume.skip
	resuming := !cursorTimestamp.IsZero()
	if resuming {
		sinceTime := cursorTimestamp.Add(-time.Nanosecond)
		options.SinceTime = &sinceTime
		options.TailLines = 0
	}
	body, err := client.streamPodLogs(ctx, source.Namespace, source.Pod, options)
	if err != nil {
		return err
	}
	defer body.Close()

	reader := bufio.NewReaderSize(body, logStreamReadBuffer)
	for {
		raw, err := readLogStreamRecord(reader)
		if err != nil {
			if errors.Is(err, io.EOF) {
				err = nil
			}
			if ctx.Err() != nil {
				err = nil
			}
			return err
		}
		timestamp, line := parseTimedLogLine(raw)
		if resuming {
			if !timestamp.IsZero() {
				if timestamp.Before(cursorTimestamp) {
					continue
				}
				if timestamp.Equal(cursorTimestamp) && skipCount > 0 {
					skipCount--
					continue
				}
			} else if skipCount > 0 {
				skipCount--
				continue
			}
		}
		if !yield(logStreamLine{Source: source, Timestamp: timestamp, Line: line}) {
			return ctx.Err()
		}
	}

}

func readLogStreamRecord(reader *bufio.Reader) (string, error) {
	var (
		buf       []byte
		truncated bool
	)
	for {
		fragment, err := reader.ReadSlice('\n')
		if len(fragment) > 0 && !truncated {
			remaining := logStreamMaxLineBytes - len(buf)
			if remaining > 0 {
				if len(fragment) <= remaining {
					buf = append(buf, fragment...)
				} else {
					buf = append(buf, fragment[:remaining]...)
					truncated = true
				}
			} else {
				truncated = true
			}
		}
		switch {
		case err == nil:
			line := strings.TrimSuffix(string(buf), "\n")
			line = strings.TrimSuffix(line, "\r")
			if truncated {
				line += fmt.Sprintf(" [truncated: log line exceeded %d bytes]", logStreamMaxLineBytes)
			}
			return line, nil
		case errors.Is(err, bufio.ErrBufferFull):
			continue
		case errors.Is(err, io.EOF):
			if len(buf) == 0 && !truncated {
				return "", io.EOF
			}
			line := strings.TrimSuffix(string(buf), "\n")
			line = strings.TrimSuffix(line, "\r")
			if truncated {
				line += fmt.Sprintf(" [truncated: log line exceeded %d bytes]", logStreamMaxLineBytes)
			}
			return line, nil
		default:
			return "", err
		}
	}
}

func (s *Server) handleStreamAppBuildLogs(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	app, allowed := s.loadAuthorizedAppMetadata(w, r, principal)
	if !allowed {
		return
	}

	op, err := s.resolveBuildOperation(app, strings.TrimSpace(r.URL.Query().Get("operation_id")))
	if err != nil {
		s.writeStoreError(w, err)
		return
	}

	tailLines, err := parseTailLines(r.URL.Query().Get("tail_lines"))
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	follow, err := parseFollowQuery(r.URL.Query().Get("follow"), true)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	cursor, err := logStreamCursorFromRequest(r)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	client, err := s.newLogsClient("")
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	jobName, initialSources, initialPods, err := discoverBuildLogSources(r.Context(), client, op.ID)
	if err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}

	stream, err := newSSEWriter(w)
	if err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	cursorID := cursor.encode()
	if err := stream.writeRetry(logStreamRetryMS); err != nil {
		return
	}
	if err := stream.writeEvent("ready", cursorID, buildLogStreamReadyEvent{
		logStreamReadyEvent: logStreamReadyEvent{
			Cursor: cursorID,
			Stream: "build",
			Follow: follow,
		},
		OperationID:   op.ID,
		BuildStrategy: buildStrategyFromOperation(op),
	}); err != nil {
		return
	}

	statusEvent := buildLogStreamStatusEvent{
		Cursor:          cursorID,
		OperationID:     op.ID,
		OperationStatus: op.Status,
		JobName:         jobName,
		Pods:            initialPods,
		BuildStrategy:   buildStrategyFromOperation(op),
		ErrorMessage:    op.ErrorMessage,
		ResultMessage:   op.ResultMessage,
		LastUpdatedAt:   op.UpdatedAt,
		CompletedAt:     op.CompletedAt,
		StartedAt:       op.StartedAt,
	}
	if err := stream.writeEvent("status", cursorID, statusEvent); err != nil {
		return
	}

	tuning := s.logStreamTuning.normalized()
	ticker := time.NewTicker(tuning.PollInterval)
	heartbeatTicker := time.NewTicker(tuning.HeartbeatInterval)
	defer ticker.Stop()
	defer heartbeatTicker.Stop()

	lines := make(chan logStreamLine, 64)
	done := make(chan logStreamSourceDone, 32)
	active := map[string]context.CancelFunc{}
	sealed := map[string]struct{}{}
	currentOp := op
	currentJobName := jobName
	currentPods := append([]string(nil), initialPods...)
	lastStatus := buildLogStatusStateFromOperation(currentOp, currentJobName, currentPods)

	attachSources := func(sources []logStreamSourceSpec) {
		for _, source := range sources {
			sourceID := source.ID()
			if _, ok := active[sourceID]; ok {
				continue
			}
			if _, ok := sealed[sourceID]; ok {
				continue
			}
			sourceCtx, cancel := context.WithCancel(r.Context())
			active[sourceID] = cancel
			// Snapshot this source's position before starting the goroutine;
			// only the SSE loop may access the live cursor map.
			go pumpLogSource(sourceCtx, client, source, follow, tailLines, cursor.resume(sourceID), lines, done)
		}
	}
	attachSources(initialSources)

	if !follow && len(active) == 0 {
		_ = stream.writeEvent("end", cursorID, logStreamEndEvent{
			Cursor:          cursorID,
			Reason:          buildStreamEndReason(currentOp.Status),
			OperationStatus: currentOp.Status,
		})
		return
	}

	for {
		select {
		case line := <-lines:
			cursorID = cursor.advance(line.Source.ID(), line.Timestamp)
			event := logStreamLogEvent{
				Cursor: cursorID,
				Source: line.Source,
				Line:   line.Line,
			}
			if !line.Timestamp.IsZero() {
				event.Timestamp = line.Timestamp.UTC().Format(time.RFC3339Nano)
			}
			if err := stream.writeEvent("log", cursorID, event); err != nil {
				return
			}
		case result := <-done:
			if cancel, ok := active[result.Source.ID()]; ok {
				cancel()
				delete(active, result.Source.ID())
			}
			if result.Source.Previous || isTerminalPodPhase(result.Source.Phase) {
				sealed[result.Source.ID()] = struct{}{}
			}
			if result.Err != nil {
				if err := stream.writeEvent("warning", cursorID, logStreamWarningEvent{
					Cursor:  cursorID,
					Message: result.Err.Error(),
					Source:  &result.Source,
				}); err != nil {
					return
				}
			}
			if !follow && len(active) == 0 && len(lines) == 0 {
				_ = stream.writeEvent("end", cursorID, logStreamEndEvent{
					Cursor:          cursorID,
					Reason:          buildStreamEndReason(currentOp.Status),
					OperationStatus: currentOp.Status,
				})
				return
			}
			if isTerminalOperationStatus(currentOp.Status) && len(active) == 0 && len(lines) == 0 {
				_ = stream.writeEvent("end", cursorID, logStreamEndEvent{
					Cursor:          cursorID,
					Reason:          buildStreamEndReason(currentOp.Status),
					OperationStatus: currentOp.Status,
				})
				return
			}
		case <-ticker.C:
			nextOp, err := s.store.GetOperation(currentOp.ID)
			if err == nil {
				currentOp = nextOp
			} else if err := stream.writeEvent("warning", cursorID, logStreamWarningEvent{
				Cursor:  cursorID,
				Message: err.Error(),
			}); err != nil {
				return
			}

			nextJobName, sources, pods, err := discoverBuildLogSources(r.Context(), client, currentOp.ID)
			if err == nil {
				currentJobName = nextJobName
				currentPods = append(currentPods[:0], pods...)
				attachSources(sources)
			} else if err := stream.writeEvent("warning", cursorID, logStreamWarningEvent{
				Cursor:  cursorID,
				Message: err.Error(),
			}); err != nil {
				return
			}

			nextStatus := buildLogStatusStateFromOperation(currentOp, currentJobName, currentPods)
			if nextStatus != lastStatus {
				lastStatus = nextStatus
				if err := stream.writeEvent("status", cursorID, buildLogStreamStatusEvent{
					Cursor:          cursorID,
					OperationID:     currentOp.ID,
					OperationStatus: currentOp.Status,
					JobName:         currentJobName,
					Pods:            append([]string(nil), currentPods...),
					BuildStrategy:   buildStrategyFromOperation(currentOp),
					ErrorMessage:    currentOp.ErrorMessage,
					ResultMessage:   currentOp.ResultMessage,
					LastUpdatedAt:   currentOp.UpdatedAt,
					CompletedAt:     currentOp.CompletedAt,
					StartedAt:       currentOp.StartedAt,
				}); err != nil {
					return
				}
			}
			if !follow && len(active) == 0 && len(lines) == 0 {
				_ = stream.writeEvent("end", cursorID, logStreamEndEvent{
					Cursor:          cursorID,
					Reason:          buildStreamEndReason(currentOp.Status),
					OperationStatus: currentOp.Status,
				})
				return
			}
			if isTerminalOperationStatus(currentOp.Status) && len(active) == 0 && len(lines) == 0 {
				_ = stream.writeEvent("end", cursorID, logStreamEndEvent{
					Cursor:          cursorID,
					Reason:          buildStreamEndReason(currentOp.Status),
					OperationStatus: currentOp.Status,
				})
				return
			}
		case <-heartbeatTicker.C:
			if err := stream.writeEvent("heartbeat", cursorID, logStreamHeartbeatEvent{
				Cursor: cursorID,
				Time:   time.Now().UTC(),
			}); err != nil {
				return
			}
		case <-r.Context().Done():
			return
		}
	}
}

func (s *Server) handleStreamAppRuntimeLogs(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	component := strings.TrimSpace(strings.ToLower(r.URL.Query().Get("component")))
	if component == "" {
		component = "app"
	}
	if component != "app" && component != "postgres" {
		httpx.WriteError(w, http.StatusBadRequest, "component must be app or postgres")
		return
	}

	var (
		app     model.App
		allowed bool
	)
	if component == "postgres" {
		app, allowed = s.loadAuthorizedApp(w, r, principal)
	} else {
		app, allowed = s.loadAuthorizedAppMetadata(w, r, principal)
	}
	if !allowed {
		return
	}

	runtimeObj, err := s.store.GetRuntime(app.Spec.RuntimeID)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if runtimeObj.Type == model.RuntimeTypeExternalOwned {
		httpx.WriteError(w, http.StatusBadRequest, "runtime logs are only available for managed runtimes")
		return
	}

	tailLines, err := parseTailLines(r.URL.Query().Get("tail_lines"))
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	previous, err := parseBoolQuery(r.URL.Query().Get("previous"))
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	followDefault := !previous
	follow, err := parseFollowQuery(r.URL.Query().Get("follow"), followDefault)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	requestedPod := strings.TrimSpace(r.URL.Query().Get("pod"))
	cursor, err := logStreamCursorFromRequest(r)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	namespace := runtime.NamespaceForTenant(app.TenantID)
	client, err := s.newLogsClient(namespace)
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	selector, containerName, err := runtimeLogTarget(app, component)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	currentOnly := follow && requestedPod == "" && !previous
	discover := func() ([]logStreamSourceSpec, []string, error) {
		if !follow {
			return discoverRuntimeLogSources(r.Context(), client, namespace, selector, component, containerName, requestedPod, previous, currentOnly)
		}
		pods, err := s.runtimeLogDiscovery.list(r.Context(), client, namespace, selector, s.logStreamTuning.normalized().PollInterval)
		if err != nil {
			return nil, nil, err
		}
		sources, names := runtimeLogSourcesFromPods(pods, namespace, component, containerName, requestedPod, previous, currentOnly)
		return sources, names, nil
	}
	initialSources, initialPods, err := discover()
	if err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if len(initialPods) == 0 && (requestedPod != "" || !follow) {
		httpx.WriteError(w, http.StatusNotFound, "no matching pods found")
		return
	}

	stream, err := newSSEWriter(w)
	if err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	cursorID := cursor.encode()
	if err := stream.writeRetry(logStreamRetryMS); err != nil {
		return
	}
	if err := stream.writeEvent("ready", cursorID, runtimeLogStreamReadyEvent{
		logStreamReadyEvent: logStreamReadyEvent{
			Cursor: cursorID,
			Stream: "runtime",
			Follow: follow,
		},
		Component: component,
		Namespace: namespace,
		Selector:  selector,
		Container: containerName,
		Previous:  previous,
	}); err != nil {
		return
	}
	if err := stream.writeEvent("state", cursorID, runtimeLogStreamStateEvent{
		Cursor:    cursorID,
		Component: component,
		Namespace: namespace,
		Selector:  selector,
		Container: containerName,
		Pods:      initialPods,
		Follow:    follow,
		Previous:  previous,
	}); err != nil {
		return
	}

	tuning := s.logStreamTuning.normalized()
	ticker := time.NewTicker(tuning.PollInterval)
	heartbeatTicker := time.NewTicker(tuning.HeartbeatInterval)
	defer ticker.Stop()
	defer heartbeatTicker.Stop()

	type attachment struct {
		version uint64
		source  logStreamSourceSpec
		cancel  context.CancelFunc
	}
	type runtimeLogEvent struct {
		version uint64
		source  logStreamSourceSpec
		line    *logStreamLine
		err     error
	}
	// Lines and terminal events for an attachment share one FIFO. A delayed
	// completion cannot reopen from a cursor that predates buffered lines.
	events := make(chan runtimeLogEvent, 64)
	active := map[string]attachment{}
	sealed := map[string]logStreamSourceSpec{}
	var version uint64
	lastPodsKey := strings.Join(initialPods, "\x00")

	attachSources := func(sources []logStreamSourceSpec) {
		for _, source := range sources {
			sourceID := source.ID()
			if existing, ok := active[sourceID]; ok {
				if sameLogIncarnation(existing.source, source) {
					continue
				}
				existing.cancel()
				delete(active, sourceID)
			}
			if existing, ok := sealed[sourceID]; ok && sameLogIncarnation(existing, source) {
				continue
			}
			sourceCtx, cancel := context.WithCancel(r.Context())
			version++
			attachVersion := version
			active[sourceID] = attachment{attachVersion, source, cancel}
			resume := cursor.resume(sourceID)
			go func() {
				send := func(line *logStreamLine, err error) bool {
					select {
					case events <- runtimeLogEvent{attachVersion, source, line, err}:
						return true
					case <-sourceCtx.Done():
						return false
					}
				}
				yield := func(line logStreamLine) bool { return send(&line, nil) }
				var err error
				if follow && !source.Previous && !isTerminalPodPhase(source.Phase) {
					key := logFollowKey{discovery: runtimeLogDiscoveryKey{namespace, selector}, appID: app.ID, sourceID: sourceID, podUID: source.podUID, container: source.containerID, tail: tailLines, resume: resume}
					err = s.runtimeLogFollow.follow(sourceCtx, client, key, source, yield)
				} else {
					err = readLogSource(sourceCtx, client, source, follow, tailLines, resume, yield)
				}
				send(nil, err)
			}()
		}
	}
	attachSources(initialSources)

	if !follow && len(active) == 0 {
		_ = stream.writeEvent("end", cursorID, logStreamEndEvent{
			Cursor: cursorID,
			Reason: "snapshot_complete",
		})
		return
	}

	for {
		select {
		case item := <-events:
			sourceID := item.source.ID()
			current, ok := active[sourceID]
			if !ok || current.version != item.version {
				continue
			}
			if line := item.line; line != nil {
				cursorID = cursor.advance(sourceID, line.Timestamp)
				event := logStreamLogEvent{Cursor: cursorID, Source: item.source, Line: line.Line}
				if !line.Timestamp.IsZero() {
					event.Timestamp = line.Timestamp.UTC().Format(time.RFC3339Nano)
				}
				if err := stream.writeEvent("log", cursorID, event); err != nil {
					return
				}
				continue
			}
			current.cancel()
			delete(active, sourceID)
			if item.source.Previous || isTerminalPodPhase(item.source.Phase) {
				sealed[sourceID] = item.source
			}
			if item.err != nil {
				if err := stream.writeEvent("warning", cursorID, logStreamWarningEvent{
					Cursor:  cursorID,
					Message: item.err.Error(),
					Source:  &item.source,
				}); err != nil {
					return
				}
			}
			if !follow && len(active) == 0 {
				_ = stream.writeEvent("end", cursorID, logStreamEndEvent{
					Cursor: cursorID,
					Reason: "snapshot_complete",
				})
				return
			}
		case <-ticker.C:
			sources, pods, err := discover()
			if err != nil {
				if err := stream.writeEvent("warning", cursorID, logStreamWarningEvent{
					Cursor:  cursorID,
					Message: err.Error(),
				}); err != nil {
					return
				}
				continue
			}
			podsKey := strings.Join(pods, "\x00")
			if podsKey != lastPodsKey {
				lastPodsKey = podsKey
				if err := stream.writeEvent("state", cursorID, runtimeLogStreamStateEvent{
					Cursor:    cursorID,
					Component: component,
					Namespace: namespace,
					Selector:  selector,
					Container: containerName,
					Pods:      pods,
					Follow:    follow,
					Previous:  previous,
				}); err != nil {
					return
				}
			}
			desired := make(map[string]struct{}, len(sources))
			for _, source := range sources {
				desired[source.ID()] = struct{}{}
			}
			for id, item := range active {
				if _, ok := desired[id]; !ok {
					item.cancel()
					delete(active, id)
				}
			}
			for id := range sealed {
				if _, ok := desired[id]; !ok {
					delete(sealed, id)
				}
			}
			attachSources(sources)
		case <-heartbeatTicker.C:
			if err := stream.writeEvent("heartbeat", cursorID, logStreamHeartbeatEvent{
				Cursor: cursorID,
				Time:   time.Now().UTC(),
			}); err != nil {
				return
			}
		case <-r.Context().Done():
			return
		}
	}
}
