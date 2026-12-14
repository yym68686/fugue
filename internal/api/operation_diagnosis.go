package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"

	"sort"
	"strings"
	"time"

	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/operationexecution"
	"fugue/internal/operationqueue"
	"fugue/internal/operationqueue/policy"
	"fugue/internal/operationview"
	"fugue/internal/store"
)

var diagnosisBuilderPlacementProfilePattern = regexp.MustCompile(`profile ([A-Za-z0-9_-]+)`)

func (s *Server) handleGetOperationDiagnosis(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	op, err := s.loadAuthorizedOperation(principal, r.PathValue("id"))
	if err != nil {
		s.writeOperationReadError(w, err)
		return
	}
	diagnosis, err := s.diagnoseOperation(r.Context(), principal, op)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if err := s.attachOperationEvidenceDiagnosis(r.Context(), op, &diagnosis); err != nil {
		s.writeStoreError(w, err)
		return
	}
	// Only operation-scoped evidence (including explicitly linked dependencies)
	// can explain this operation. App backup history is not a dependency.
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"diagnosis": operationview.RedactDiagnosis(diagnosis)})
}

func (s *Server) attachOperationEvidenceDiagnosis(ctx context.Context, op model.Operation, diagnosis *model.OperationDiagnosis) error {
	if diagnosis == nil {
		return nil
	}
	operationview.SetDefaultDiagnosisConfidence(op, diagnosis)
	if isSafeRolloutOperationWait(op) {
		// Earlier scheduling and Pod evidence cannot explain a later handoff wait.
		return nil
	}
	evidence, err := s.store.ListOperationEvidence(model.OperationEvidenceFilter{
		TenantID:               op.TenantID,
		PlatformAdmin:          true,
		OperationID:            op.ID,
		Limit:                  1000,
		IncludeMigrationLedger: op.Type == model.OperationTypeMigrate,
	})
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil
		}
		return err
	}
	operationview.ApplyDiagnosisEvidence(op, evidence, diagnosis)
	return nil
}

func appendUniqueStrings(values []string, additions ...string) []string {
	seen := map[string]struct{}{}
	out := make([]string, 0, len(values)+len(additions))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	for _, value := range additions {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	return out
}

// Use one permission-scoped observation for readiness, explanation and rank.
type diagnosisQueue struct {
	pending  *model.Operation
	snapshot policy.Snapshot
	lane     []model.Operation
	decision policy.Decision
	now      time.Time
}

func (s *Server) diagnosisQueue(ctx context.Context, principal model.Principal, op model.Operation) (diagnosisQueue, error) {
	active, err := s.store.ListTenantActiveOperations(ctx, op.TenantID)
	if err != nil {
		return diagnosisQueue{}, err
	}
	ids := make([]string, 0, len(active))
	for _, item := range active {
		ids = append(ids, item.AppID)
	}
	direct, err := s.store.ListAppsMetadataByIDs(ids)
	if err != nil {
		return diagnosisQueue{}, err
	}
	visible := make(map[string]bool)
	scoped := direct[:0]
	for _, app := range direct {
		if app.TenantID == op.TenantID && principalAllowsApp(principal, app) {
			visible[app.ID] = true
			scoped = append(scoped, app)
		}
	}
	var q diagnosisQueue
	var ops []model.Operation
	for i, item := range active {
		if !visible[item.AppID] || item.TenantID != op.TenantID {
			continue
		}
		ops = append(ops, item)
		if policy.LaneFor(item) != policy.LaneFor(op) {
			continue
		}
		q.lane = append(q.lane, item)
		if operationexecution.SamePendingSnapshot(op, item) {
			q.pending = &active[i]
		}
	}
	apps, err := operationqueue.WithDependencyApps(s.store, ops, policy.LaneFor(op), scoped)
	if err != nil {
		return diagnosisQueue{}, err
	}
	allowed := apps[:0]
	for _, app := range apps {
		if app.TenantID == op.TenantID && principalAllowsApp(principal, app) {
			allowed = append(allowed, app)
		}
	}
	q.snapshot = policy.NewSnapshot(ops, allowed)
	q.now = time.Now().UTC()
	q.decision = policy.Decision{Reason: policy.Unknown}
	if q.pending != nil {
		q.decision = q.snapshot.Evaluate(*q.pending, q.now)
	}
	return q, nil
}

func (s *Server) diagnoseOperation(ctx context.Context, principal model.Principal, op model.Operation) (model.OperationDiagnosis, error) {
	q, err := s.diagnosisQueue(ctx, principal, op)
	if err != nil {
		return model.OperationDiagnosis{}, err
	}
	if q.pending != nil {
		// Use the same persisted timestamps for turn order, retry and rank.
		op = *q.pending
	}
	diagnosis, err := s.explainOperation(ctx, op, q)
	if err != nil {
		return model.OperationDiagnosis{}, err
	}
	switch op.Status {
	case model.OperationStatusPending:
		diagnosis.QueueDecision = queueDecisionName(q.decision)
		diagnosis.RetryAt = op.RetryAt
	case model.OperationStatusRunning:
		if op.ExecutionMode == model.ExecutionModeManaged {
			diagnosis.InterruptionPolicy = string(operationexecution.OnInterruption(op))
		}
	}
	err = s.attachOperationControllerLaneDiagnosis(principal, op, q, &diagnosis)
	return diagnosis, err
}

func queueDecisionName(decision policy.Decision) string {
	switch decision.Reason {
	case policy.Ready:
		return "ready"
	case policy.RetryWait:
		return "retry_wait"
	case policy.AppBusy:
		return "app_busy"
	case policy.Superseded:
		return "superseded"
	case policy.DependencyActive, policy.RevisionPending:
		return "dependency_wait"
	default:
		if decision.Failure != "" {
			return "dependency_failure"
		}
		return "unknown"
	}
}

func (s *Server) explainOperation(ctx context.Context, op model.Operation, q diagnosisQueue) (model.OperationDiagnosis, error) {
	app, appFound, err := s.getDiagnosisApp(op.AppID)
	if err != nil {
		return model.OperationDiagnosis{}, err
	}
	if isSafeRolloutOperationWait(op) {
		category, hint := "safe-rollout-traffic-confirmation", "The rollout will retry automatically. Inspect its release attempt and Edge publication evidence."
		if model.OperationObservingCanonicalEdgeConfirmation(op) {
			category, hint = "safe-rollout-final-edge-confirmation", "The canonical Service was ready at handoff. Inspect final Edge publication and receipt evidence; the rollout waits or retries automatically."
		}
		if model.OperationWaitingForCanonicalHandoff(op) {
			category, hint = "safe-rollout-canonical-handoff", "The rollout will retry automatically. Inspect the release attempt for stable Service and old connection drain evidence."
		}
		return model.OperationDiagnosis{
			Category: category,
			Summary:  strings.TrimSpace(op.ResultMessage),
			Hint:     hint,
			AppName:  diagnosisAppName(app, appFound),
			Service:  diagnosisComposeService(op, app, appFound),
		}, nil
	}
	imageDiagnosis, err := s.diagnoseDeployImageState(ctx, op, app, appFound)
	if err != nil {
		return model.OperationDiagnosis{}, err
	}

	switch strings.TrimSpace(op.Status) {
	case model.OperationStatusPending:
		if imageDiagnosis != nil {
			return *imageDiagnosis, nil
		}
		return diagnosePendingOperation(op, app, appFound, q)
	case model.OperationStatusWaitingAgent:
		if imageDiagnosis != nil {
			return *imageDiagnosis, nil
		}
		runtimeID := firstNonEmpty(strings.TrimSpace(op.AssignedRuntimeID), strings.TrimSpace(op.TargetRuntimeID))
		summary := "waiting for an external runtime agent to pick up the task"
		if runtimeID != "" {
			summary = fmt.Sprintf("waiting for external runtime agent on runtime %q to pick up the task", runtimeID)
		}
		return model.OperationDiagnosis{
			Category: "waiting-agent",
			Summary:  summary,
			Hint:     "Check the target runtime connection and agent health with fugue runtime show or fugue runtime doctor.",
			AppName:  diagnosisAppName(app, appFound),
			Service:  diagnosisComposeService(op, app, appFound),
		}, nil
	case model.OperationStatusRunning:
		if imageDiagnosis != nil {
			return *imageDiagnosis, nil
		}
		if runtimeDiagnosis, ok := s.diagnoseRunningDeployRuntimeBlock(ctx, op, app, appFound); ok {
			return runtimeDiagnosis, nil
		}
		summary := firstNonEmpty(strings.TrimSpace(op.ResultMessage), "operation has been claimed and is running")
		return model.OperationDiagnosis{
			Category: "running",
			Summary:  summary,
			Hint:     "Inspect the relevant build or runtime logs if this stays in progress longer than expected.",
			AppName:  diagnosisAppName(app, appFound),
			Service:  diagnosisComposeService(op, app, appFound),
		}, nil
	case model.OperationStatusCompleted:
		summary := "operation completed"
		if message := strings.TrimSpace(op.ResultMessage); message != "" {
			summary = message
		}
		return model.OperationDiagnosis{
			Category: "completed",
			Summary:  summary,
			AppName:  diagnosisAppName(app, appFound),
			Service:  diagnosisComposeService(op, app, appFound),
		}, nil
	case model.OperationStatusFailed:
		return s.diagnoseFailedOperation(ctx, op, app, appFound)
	default:
		summary := firstNonEmpty(strings.TrimSpace(op.ResultMessage), "operation status is unknown")
		return model.OperationDiagnosis{
			Category: firstNonEmpty(strings.TrimSpace(op.Status), "unknown"),
			Summary:  summary,
			AppName:  diagnosisAppName(app, appFound),
			Service:  diagnosisComposeService(op, app, appFound),
		}, nil
	}
}

func (s *Server) diagnoseRunningDeployRuntimeBlock(ctx context.Context, op model.Operation, app model.App, appFound bool) (model.OperationDiagnosis, bool) {
	if !appFound || !strings.EqualFold(strings.TrimSpace(op.Type), model.OperationTypeDeploy) {
		return model.OperationDiagnosis{}, false
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "/", nil)
	if err != nil {
		return model.OperationDiagnosis{}, false
	}
	runtimeDiagnosis, err := s.diagnoseAppRuntime(req, app, "app")
	if err != nil {
		return model.OperationDiagnosis{}, false
	}
	category := strings.TrimSpace(runtimeDiagnosis.Category)
	switch category {
	case "rollout-unschedulable", "unschedulable", "volume-affinity-conflict", "evicted-disk-pressure-volume-affinity":
	default:
		return model.OperationDiagnosis{}, false
	}
	return model.OperationDiagnosis{
		Category: "rollout-unschedulable",
		Summary:  firstNonEmpty(strings.TrimSpace(runtimeDiagnosis.Summary), "deploy rollout is blocked by Kubernetes scheduling"),
		Hint:     firstNonEmpty(strings.TrimSpace(runtimeDiagnosis.Hint), "Inspect node capacity, taints, and the app runtime pod events before retrying the deploy."),
		AppName:  diagnosisAppName(app, appFound),
		Service:  diagnosisComposeService(op, app, appFound),
		Evidence: append([]string(nil), runtimeDiagnosis.Evidence...),
	}, true
}

func (s *Server) diagnoseFailedOperation(ctx context.Context, op model.Operation, app model.App, appFound bool) (model.OperationDiagnosis, error) {
	summary := "operation failed"
	if message := firstNonEmpty(strings.TrimSpace(op.ErrorMessage), strings.TrimSpace(op.ResultMessage)); message != "" {
		summary = message
	}
	if diagnosis, ok := s.diagnoseMissingManifestFailure(ctx, op, app, appFound, summary); ok {
		return diagnosis, nil
	}
	if diagnosis, ok := s.diagnoseFailedBuilderPlacement(ctx, op, app, appFound, summary); ok {
		return diagnosis, nil
	}
	return model.OperationDiagnosis{
		Category: "failed",
		Summary:  summary,
		AppName:  diagnosisAppName(app, appFound),
		Service:  diagnosisComposeService(op, app, appFound),
	}, nil
}

func (s *Server) diagnoseMissingManifestFailure(ctx context.Context, op model.Operation, app model.App, appFound bool, message string) (model.OperationDiagnosis, bool) {
	if !containsMissingManifestSignal(message) {
		return model.OperationDiagnosis{}, false
	}

	runtimeImageRef := ""
	if op.DesiredSpec != nil {
		runtimeImageRef = strings.TrimSpace(op.DesiredSpec.Image)
	}
	managedImageRef := ""
	if op.DesiredSource != nil {
		managedImageRef = strings.TrimSpace(op.DesiredSource.ResolvedImageRef)
	}
	if managedImageRef == "" {
		managedImageRef = s.managedImageRefFromRuntimeValue(runtimeImageRef)
	}

	evidence := []string{}
	if runtimeImageRef != "" {
		evidence = append(evidence, "operation desired runtime image: "+runtimeImageRef)
	}
	if managedImageRef != "" {
		evidence = append(evidence, "operation desired managed image: "+managedImageRef)
	}
	if appFound {
		if app.Spec.Image != "" {
			evidence = append(evidence, "app spec image: "+strings.TrimSpace(app.Spec.Image))
		}
		for _, reference := range s.liveManagedImageReferences(ctx, []model.App{app}) {
			if managedImageRef == "" || reference.ImageRef == managedImageRef {
				evidence = append(evidence, reference.Source+": "+reference.ImageRef)
			}
		}
	}

	target := firstNonEmpty(runtimeImageRef, managedImageRef)
	summary := "operation references a registry manifest that is missing"
	if target != "" {
		summary = fmt.Sprintf("operation references image %q, but that registry manifest is missing", target)
	}
	return model.OperationDiagnosis{
		Category: "image-manifest-missing",
		Summary:  summary,
		Hint:     "Inspect app image inventory and live deployment drift; redeploy to an available image before pruning old registry digests.",
		AppName:  diagnosisAppName(app, appFound),
		Service:  diagnosisComposeService(op, app, appFound),
		Evidence: evidence,
	}, true
}

func containsMissingManifestSignal(message string) bool {
	message = strings.ToLower(strings.TrimSpace(message))
	return strings.Contains(message, "manifest_unknown") || strings.Contains(message, "manifest unknown")
}

func (s *Server) diagnoseFailedBuilderPlacement(ctx context.Context, op model.Operation, app model.App, appFound bool, message string) (model.OperationDiagnosis, bool) {
	message = strings.TrimSpace(message)
	if !strings.Contains(message, "select builder placement:") {
		return model.OperationDiagnosis{}, false
	}
	buildStrategy := ""
	if op.DesiredSource != nil {
		buildStrategy = strings.TrimSpace(op.DesiredSource.BuildStrategy)
	}
	profile := diagnosisBuilderPlacementProfile(message)
	category := diagnosisBuilderPlacementCategory(message)
	diagnosis := model.OperationDiagnosis{
		Category: category,
		Summary:  diagnosisBuilderPlacementSummary(category, profile, buildStrategy, message),
		Hint:     diagnosisBuilderPlacementHint(category),
		AppName:  diagnosisAppName(app, appFound),
		Service:  diagnosisComposeService(op, app, appFound),
	}
	// Only the captured admission inputs establish this attempt's effective
	// profile, OOM floor, storage retry tier and node constraints. Re-running an
	// inspection from desired source/default policy can misdiagnose the failure.
	items, err := s.store.ListOperationEvidence(model.OperationEvidenceFilter{
		TenantID: op.TenantID, PlatformAdmin: true, OperationID: op.ID,
		Types: []string{model.OperationEvidenceTypeBuildAttempt}, Limit: 1000,
	})
	if err != nil {
		diagnosis.MissingEvidence = []string{"builder_placement_snapshot"}
		diagnosis.Confidence = model.OperationEvidenceConfidenceInsufficientEvidence
		return diagnosis, true
	}
	var latest model.OperationEvidence
	type admissionPayload struct {
		Attempt     model.BuilderAttemptEvidence `json:"build_attempt"`
		Diagnostics struct {
			Placement *model.BuilderPlacementInspection `json:"builder_placement"`
		} `json:"builder_diagnostics"`
	}
	var captured admissionPayload
	for _, item := range items {
		data, marshalErr := json.Marshal(item.Payload)
		var candidate admissionPayload
		if marshalErr != nil || json.Unmarshal(data, &candidate) != nil || candidate.Attempt.Attempt < 1 {
			continue
		}
		if latest.ID == "" || candidate.Attempt.Attempt > captured.Attempt.Attempt || (candidate.Attempt.Attempt == captured.Attempt.Attempt && item.ObservedAt.After(latest.ObservedAt)) {
			latest, captured = item, candidate
		}
	}
	inspection := captured.Diagnostics.Placement
	if captured.Attempt.Outcome != "rejected" || inspection == nil || inspection.ObservedAt == nil || inspection.Profile == "" {
		diagnosis.Confidence = model.OperationEvidenceConfidenceInsufficientEvidence
		diagnosis.MissingEvidence = []string{"builder_placement_snapshot", "effective_builder_retry_policy"}
		diagnosis.Hint = "Historical admission inputs were not captured. Current node state cannot establish the cause; inspect a subsequent attempt's persisted builder evidence."
		return diagnosis, true
	}
	diagnosis.PrimaryEvidenceID = latest.ID
	diagnosis.Confidence = latest.Confidence
	diagnosis.MissingEvidence = append([]string(nil), captured.Attempt.MissingEvidence...)
	diagnosis.BuilderPlacement = inspection
	diagnosis.Summary = diagnosisBuilderPlacementSummary(category, inspection.Profile, inspection.BuildStrategy, message)
	diagnosis.Evidence = append(diagnosis.Evidence, "historical builder admission snapshot: "+latest.ID)
	diagnosis.Evidence = append(diagnosis.Evidence, diagnosisBuilderPlacementEvidence(*inspection)...)
	return diagnosis, true
}

func diagnosisBuilderPlacementProfile(message string) string {
	match := diagnosisBuilderPlacementProfilePattern.FindStringSubmatch(strings.TrimSpace(message))
	if len(match) < 2 {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(match[1]))
}

func diagnosisBuilderPlacementCategory(message string) string {
	message = strings.ToLower(strings.TrimSpace(message))
	switch {
	case strings.Contains(message, "builder_memory_not_increased"):
		return "builder-memory-admission-rejected"
	case strings.Contains(message, "after lock contention"):
		return "builder-lock-contention"
	case strings.Contains(message, "load builder node stats summaries"):
		return "builder-node-summary-unavailable"
	case strings.Contains(message, "insufficient resources for profile"):
		return "builder-insufficient-resources"
	case strings.Contains(message, "no eligible builder nodes"):
		return "builder-no-eligible-nodes"
	default:
		return "builder-placement-failed"
	}
}

func diagnosisBuilderPlacementSummary(category, profile, buildStrategy, fallback string) string {
	target := "builder nodes"
	if strings.TrimSpace(profile) != "" {
		target = fmt.Sprintf("%s for profile %q", target, strings.TrimSpace(profile))
	} else if strings.TrimSpace(buildStrategy) != "" {
		target = fmt.Sprintf("%s for build strategy %q", target, strings.TrimSpace(buildStrategy))
	}
	switch category {
	case "builder-lock-contention":
		return fmt.Sprintf("builder candidates were available, but every shortlisted node lost the lock race before reservation for %s", target)
	case "builder-node-summary-unavailable":
		return fmt.Sprintf("builder node stats summaries could not be loaded for the eligible %s", target)
	case "builder-no-eligible-nodes":
		return fmt.Sprintf("no %s could be reserved after node policy, statistics, and resource admission checks", target)
	case "builder-insufficient-resources":
		return fmt.Sprintf("eligible %s did not have enough unreserved CPU, memory, or temporary storage", target)
	default:
		return firstNonEmpty(strings.TrimSpace(fallback), "builder placement failed")
	}
}

func diagnosisBuilderPlacementHint(category string) string {
	switch category {
	case "builder-lock-contention":
		return "Retry after builder locks clear. The persisted snapshot records the failed admission inputs."
	case "builder-node-summary-unavailable":
		return "Check kubelet summary availability and control-plane access to the node stats endpoints for the builder nodes."
	case "builder-no-eligible-nodes":
		return "Check node build permission, readiness, taints, statistics, and resource headroom in the persisted admission snapshot."
	case "builder-insufficient-resources":
		return "Compare effective retry demand with the recorded headroom after physical safety, Kubernetes Pod requests, and active reservations. Wait for authorized capacity to become available."
	default:
		return "Inspect the builder placement snapshot below for reservations, locks, and per-node exclusion reasons."
	}
}

func diagnosisBuilderPlacementEvidence(report model.BuilderPlacementInspection) []string {
	evidence := []string{}
	if len(report.Reservations) > 0 {
		parts := make([]string, 0, len(report.Reservations))
		for _, reservation := range report.Reservations {
			label := strings.TrimSpace(reservation.Name)
			if nodeName := strings.TrimSpace(reservation.NodeName); nodeName != "" {
				label += "@" + nodeName
			}
			parts = append(parts, label)
		}
		evidence = append(evidence, "active builder reservations: "+strings.Join(parts, ", "))
	}
	if len(report.Locks) > 0 {
		parts := make([]string, 0, len(report.Locks))
		for _, lock := range report.Locks {
			label := strings.TrimSpace(lock.NodeName)
			if label == "" {
				label = strings.TrimSpace(lock.Name)
			}
			if holder := strings.TrimSpace(lock.HolderIdentity); holder != "" {
				label += " held by " + holder
			}
			parts = append(parts, label)
		}
		evidence = append(evidence, "active builder locks: "+strings.Join(parts, ", "))
	}
	excluded := make([]string, 0, len(report.Nodes))
	for _, node := range report.Nodes {
		if node.Eligible || len(node.Reasons) == 0 {
			continue
		}
		excluded = append(excluded, fmt.Sprintf("%s: %s", strings.TrimSpace(node.NodeName), strings.Join(node.Reasons, "; ")))
		if len(excluded) >= 3 {
			break
		}
	}
	if len(excluded) > 0 {
		evidence = append(evidence, "excluded nodes: "+strings.Join(excluded, " | "))
	}
	return evidence
}

func (s *Server) diagnoseDeployImageState(ctx context.Context, op model.Operation, app model.App, appFound bool) (*model.OperationDiagnosis, error) {
	if !appFound || !strings.EqualFold(strings.TrimSpace(op.Type), model.OperationTypeDeploy) || !s.appImageInventoryConfigured() {
		return nil, nil
	}
	if op.DesiredSource == nil {
		return nil, nil
	}

	runtimeImageRef := ""
	if op.DesiredSpec != nil {
		runtimeImageRef = strings.TrimSpace(op.DesiredSpec.Image)
	}
	candidate, ok := s.buildAppImageCandidate(app, op.DesiredSource, runtimeImageRef, false, appImageOperationTimestamp(op))
	if !ok {
		return nil, nil
	}

	inspectResult, err := s.appImageRegistry.InspectImage(ctx, candidate.ImageRef)
	if err != nil {
		return nil, nil
	}
	if inspectResult.Exists {
		return nil, nil
	}

	// An unavailable evidence store must not hide the observed missing image.
	importID, linkErr := s.store.ImportForDeploy(ctx, op)
	if linkErr != nil && s.log != nil {
		s.log.Printf("deployment import link unavailable: %v", linkErr)
	}

	appRef := firstNonEmpty(strings.TrimSpace(app.Name), strings.TrimSpace(app.ID))
	hint := ""
	if appRef != "" {
		hint = fmt.Sprintf("Inspect build and publish with fugue app logs build %s", appRef)
		if importID != "" {
			hint += " --operation " + importID
		}
		hint += fmt.Sprintf(" and confirm the release state with fugue app overview %s.", appRef)
	}

	summary := fmt.Sprintf("deploy is waiting on missing managed image %q", strings.TrimSpace(candidate.ImageRef))
	if runtime := firstNonEmpty(strings.TrimSpace(candidate.RuntimeImageRef), runtimeImageRef); runtime != "" {
		summary = fmt.Sprintf("deploy references runtime image %q, but the managed image %q is missing from registry inventory", runtime, strings.TrimSpace(candidate.ImageRef))
	}
	if importID != "" {
		summary = fmt.Sprintf("import %s queued this deploy, but the managed image %q is missing from registry inventory", importID, strings.TrimSpace(candidate.ImageRef))
		if runtime := firstNonEmpty(strings.TrimSpace(candidate.RuntimeImageRef), runtimeImageRef); runtime != "" {
			summary = fmt.Sprintf("import %s queued this deploy for runtime image %q, but the managed image %q is missing from registry inventory", importID, runtime, strings.TrimSpace(candidate.ImageRef))
		}
	}

	return &model.OperationDiagnosis{
		Category: "deploy-image-missing",
		Summary:  summary,
		Hint:     hint,
		AppName:  diagnosisAppName(app, appFound),
		Service:  diagnosisComposeService(op, app, appFound),
	}, nil
}

func diagnosePendingOperation(op model.Operation, app model.App, appFound bool, q diagnosisQueue) (model.OperationDiagnosis, error) {
	if model.OperationWaitingForImageReplication(op) {
		return model.OperationDiagnosis{
			Category: "deploy-image-replication-pending",
			Summary:  strings.TrimSpace(op.ResultMessage),
			Hint:     "The deploy is waiting for the target node image cache to finish replication; it will retry automatically.",
			AppName:  diagnosisAppName(app, appFound),
			Service:  diagnosisComposeService(op, app, appFound),
		}, nil
	}

	snapshot, decision := q.snapshot, q.decision
	activeOpsByApp := snapshot.ActiveByApp
	if decision.Reason == policy.AppBusy {
		sameAppBlockers := policy.ClaimTurnBlockers(op, activeOpsByApp[op.AppID])
		blocked := model.OperationDiagnosis{
			Category: "app-queue", Summary: fmt.Sprintf("waiting for older queued operations on app %q", diagnosisAppName(app, appFound)),
			Hint:    "Show the older operation first. This app only advances one active operation at a time.",
			AppName: diagnosisAppName(app, appFound), Service: diagnosisComposeService(op, app, appFound),
			BlockedBy: diagnosisBuildBlockers(sameAppBlockers, map[string]model.App{app.ID: app}),
		}
		for _, blocker := range sameAppBlockers {
			if blocker.Status == model.OperationStatusRunning || blocker.Status == model.OperationStatusWaitingAgent {
				blocked.Category = "app-serial"
				blocked.Summary = fmt.Sprintf("waiting for in-flight operation on app %q to finish", blocked.AppName)
				blocked.Hint = "Wait for the blocking operation to finish or resolve it before retrying this deploy."
				break
			}
		}
		return blocked, nil
	}
	diagnosis := model.OperationDiagnosis{
		Category: "queue",
		Summary:  "no app-local or compose dependency blocker was detected; the controller has not claimed this operation yet",
		Hint:     "No direct app-local blocker was detected. If this persists, check controller health and logs.",
		AppName:  diagnosisAppName(app, appFound),
		Service:  diagnosisComposeService(op, app, appFound),
	}
	if op.StartedAt != nil {
		diagnosis.Summary = firstNonEmpty(strings.TrimSpace(op.ResultMessage), "the controller previously claimed this operation; it is pending another attempt")
	}
	projectID := strings.TrimSpace(app.ProjectID)
	provider := snapshot.AppsByID[decision.AppID]
	switch decision.Reason {
	case policy.Unknown:
		diagnosis.Category = "queue-unknown"
		diagnosis.Summary = "the active operation snapshot could not confirm this pending request"
		diagnosis.Hint = "Refresh the operation and its application before interpreting queue order."
	case policy.RetryWait:
		diagnosis.Category = "retry-wait"
		diagnosis.Summary = "waiting for the stored retry deadline"
		diagnosis.Hint = "The controller will reconsider eligibility at or after the deadline."
	case policy.Superseded:
		diagnosis.Category = "superseded"
		diagnosis.Summary = "a deletion supersedes this deployment"
		diagnosis.Hint = "Inspect the deletion operation."
	case policy.Ready:
		return diagnosis, nil
	case policy.RevisionPending, policy.DependencyActive:
		diagnosis.Category = "compose-dependency-active"
		diagnosis.BlockedBy = diagnosisBuildBlockers(activeOpsByApp[provider.ID], snapshot.AppsByID)
		if decision.Reason == policy.RevisionPending {
			diagnosis.Summary = fmt.Sprintf("waiting for compose dependency %q on app %q to finish releasing commit %.12s with the required readiness", decision.Dependency, provider.Name, op.DesiredSource.CommitSHA)
			diagnosis.Hint = "Inspect the bound dependency's build and deploy operations for this Git revision."
			return diagnosis, nil
		}
		diagnosis.Summary = fmt.Sprintf("waiting for compose dependency %q because app %q still has active operation(s)", decision.Dependency, strings.TrimSpace(provider.Name))
		diagnosis.Hint = "Inspect the blocking dependency operation first. This deploy cannot be claimed until that dependency becomes ready."
		// Only extend an actual service-name wait with a cycle explanation. Bound
		// dependencies must never be resolved to another app by its service name.
		if services := snapshot.ServicesByProject[projectID]; !policy.BoundTopology(op, app) {
			if cycle := diagnosisDetectPendingDependencyCycle(op, app, activeOpsByApp, services); len(cycle) > 0 {
				diagnosis.Category = "compose-dependency-cycle"
				diagnosis.Summary = fmt.Sprintf("circular compose dependency wait detected: %s", strings.Join(cycle, " -> "))
				diagnosis.Hint = "Break the depends_on cycle or resolve one of the blocked service deploys so the queue can make progress."
				diagnosis.DependencyChain = cycle
				diagnosis.BlockedBy = diagnosisBuildCycleBlockers(cycle, activeOpsByApp, services)
			}
		}
	default:
		diagnosis.Summary = decision.Failure
		diagnosis.Category = "compose-dependency-unavailable"
		switch decision.Reason {
		case policy.DependencyMissing:
			diagnosis.Category = "compose-dependency-missing"
			diagnosis.Hint = "The pending deploy references a service that is not present in the project anymore."
		case policy.RevisionUnavailable:
			diagnosis.Hint = "Verify the tracked source and matching dependency release before retrying."
		case policy.DependencyUnhealthy:
			diagnosis.Hint = "Deploy the dependency with its declared healthcheck before retrying this service."
		case policy.DependencyUnavailable:
			diagnosis.Hint = "Bring the dependency service back to a deployed state before retrying this deploy."
		}
	}
	return diagnosis, nil
}

func isSafeRolloutOperationWait(op model.Operation) bool {
	return model.OperationWaitingForTrafficConfirmation(op) || model.OperationWaitingForCanonicalHandoff(op) || model.OperationObservingCanonicalEdgeConfirmation(op)
}

func (s *Server) attachOperationControllerLaneDiagnosis(principal model.Principal, op model.Operation, q diagnosisQueue, diagnosis *model.OperationDiagnosis) error {
	if diagnosis == nil {
		return nil
	}
	if diagnosis.Category == "deploy-image-replication-pending" || isSafeRolloutOperationWait(op) {
		return nil
	}
	lane := policy.LaneFor(op).String()
	sameLane, appsByID := q.lane, q.snapshot.AppsByID
	medianSeconds, sampleSize, err := s.operationLaneMedianCompletedSeconds(op, lane, operationDiagnosisProjectForPrincipal(principal))
	if err != nil {
		return err
	}
	now := q.now
	laneDiagnosis := model.OperationControllerLane{
		Lane:       lane,
		Active:     make([]model.OperationControllerLaneOccupant, 0),
		SampleSize: sampleSize,
	}
	if medianSeconds != nil {
		value := *medianSeconds
		laneDiagnosis.MedianCompletedSeconds = &value
	}

	for _, active := range sameLane {
		if !model.OperationOccupiesControllerWorker(active) {
			continue
		}
		occupant := operationLaneOccupant(active, appsByID[strings.TrimSpace(active.AppID)], now, medianSeconds)
		laneDiagnosis.Active = append(laneDiagnosis.Active, occupant)
	}
	sort.Slice(laneDiagnosis.Active, func(i, j int) bool {
		left := laneDiagnosis.Active[i].StartedAt
		right := laneDiagnosis.Active[j].StartedAt
		if left != nil && right != nil && !left.Equal(*right) {
			return left.Before(*right)
		}
		return laneDiagnosis.Active[i].OperationID < laneDiagnosis.Active[j].OperationID
	})

	if q.decision.Reason == policy.Ready && op.Status == model.OperationStatusPending {
		position := 1
		for _, candidate := range sameLane {
			if strings.TrimSpace(candidate.Status) != model.OperationStatusPending || candidate.ID == op.ID {
				continue
			}
			if policy.Before(candidate, op) && q.snapshot.Evaluate(candidate, now).Reason == policy.Ready {
				position++
			}
		}
		laneDiagnosis.QueuePosition = position
		laneDiagnosis.EstimatedSecondsRemaining = operationLaneQueueEstimate(position, medianSeconds, laneDiagnosis.Active)
	} else if model.OperationOccupiesControllerWorker(op) {
		occupant := operationLaneOccupant(op, appsByID[strings.TrimSpace(op.AppID)], now, medianSeconds)
		laneDiagnosis.EstimatedSecondsRemaining = occupant.EstimatedSecondsRemaining
	}
	if len(laneDiagnosis.Active) == 0 {
		laneDiagnosis.Active = nil
	}
	diagnosis.ControllerLane = &laneDiagnosis
	return nil
}

func operationLaneQueueEstimate(position int, median *int, active []model.OperationControllerLaneOccupant) *int {
	if median == nil {
		return nil
	}
	estimate := (position - 1) * *median
	for _, blocker := range active {
		if blocker.EstimatedSecondsRemaining == nil {
			return nil
		}
		estimate += *blocker.EstimatedSecondsRemaining
	}
	return &estimate
}

func operationDiagnosisProjectForPrincipal(principal model.Principal) string {
	if principal.IsPlatformAdmin() {
		return ""
	}
	return strings.TrimSpace(principal.ProjectID)
}

func (s *Server) operationLaneMedianCompletedSeconds(op model.Operation, lane, projectID string) (*int, int, error) {
	ops, err := s.store.ListOperationSummariesFiltered(op.TenantID, false, store.OperationListFilter{
		ProjectID: projectID,
		Types:     []string{op.Type},
		Statuses:  []string{model.OperationStatusCompleted},
		Limit:     100,
	})
	if err != nil {
		return nil, 0, err
	}
	durations := make([]int, 0, len(ops))
	for _, candidate := range ops {
		if policy.LaneFor(candidate).String() != lane || candidate.StartedAt == nil || candidate.CompletedAt == nil {
			continue
		}
		seconds := int(candidate.CompletedAt.Sub(*candidate.StartedAt).Seconds())
		if seconds <= 0 {
			continue
		}
		durations = append(durations, seconds)
	}
	if len(durations) == 0 {
		return nil, 0, nil
	}
	sort.Ints(durations)
	median := durations[len(durations)/2]
	return &median, len(durations), nil
}

func operationLaneOccupant(op model.Operation, app model.App, now time.Time, medianSeconds *int) model.OperationControllerLaneOccupant {
	elapsed := int64(0)
	if op.StartedAt != nil {
		elapsed = int64(now.Sub(*op.StartedAt).Seconds())
		if elapsed < 0 {
			elapsed = 0
		}
	}
	occupant := model.OperationControllerLaneOccupant{
		OperationID:              strings.TrimSpace(op.ID),
		AppID:                    strings.TrimSpace(op.AppID),
		AppName:                  strings.TrimSpace(app.Name),
		Service:                  diagnosisComposeService(op, app, strings.TrimSpace(app.ID) != ""),
		Type:                     strings.TrimSpace(op.Type),
		Status:                   strings.TrimSpace(op.Status),
		StartedAt:                op.StartedAt,
		ElapsedSeconds:           elapsed,
		ControllerTimingSegments: op.ControllerTimingSegments,
	}
	if medianSeconds != nil && !model.OperationObservingCanonicalEdgeConfirmation(op) &&
		op.StartedAt != nil && !op.StartedAt.After(now) && elapsed < int64(*medianSeconds) {
		remaining := *medianSeconds - int(elapsed)
		occupant.EstimatedSecondsRemaining = &remaining
	}
	return occupant
}

func (s *Server) getDiagnosisApp(appID string) (model.App, bool, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return model.App{}, false, nil
	}
	app, err := s.store.GetAppMetadata(appID)
	if err != nil {
		if err == store.ErrNotFound {
			return model.App{}, false, nil
		}
		return model.App{}, false, err
	}
	return app, true, nil
}

func diagnosisComposeService(op model.Operation, app model.App, appFound bool) string {
	if op.DesiredSource != nil {
		if service := model.SlugifyOptional(strings.TrimSpace(op.DesiredSource.ComposeService)); service != "" {
			return service
		}
	}
	if appFound && app.Source != nil {
		if service := model.SlugifyOptional(strings.TrimSpace(app.Source.ComposeService)); service != "" {
			return service
		}
	}
	return ""
}

func diagnosisAppName(app model.App, appFound bool) string {
	if !appFound {
		return ""
	}
	return strings.TrimSpace(app.Name)
}

func diagnosisBuildBlockers(ops []model.Operation, appsByID map[string]model.App) []model.OperationDiagnosisBlocker {
	if len(ops) == 0 {
		return nil
	}
	blockers := make([]model.OperationDiagnosisBlocker, 0, len(ops))
	for _, op := range ops {
		app := appsByID[strings.TrimSpace(op.AppID)]
		blockers = append(blockers, model.OperationDiagnosisBlocker{
			OperationID: strings.TrimSpace(op.ID),
			AppID:       strings.TrimSpace(op.AppID),
			AppName:     strings.TrimSpace(app.Name),
			Service:     diagnosisComposeService(op, app, app.ID != ""),
			Type:        strings.TrimSpace(op.Type),
			Status:      strings.TrimSpace(op.Status),
		})
	}
	return blockers
}

func diagnosisBuildCycleBlockers(cycle []string, activeOpsByApp map[string][]model.Operation, appsByService map[string]model.App) []model.OperationDiagnosisBlocker {
	if len(cycle) == 0 {
		return nil
	}
	blockers := make([]model.OperationDiagnosisBlocker, 0, len(cycle))
	seen := map[string]struct{}{}
	for _, service := range cycle {
		service = strings.TrimSpace(service)
		if service == "" {
			continue
		}
		app, ok := appsByService[service]
		if !ok {
			continue
		}
		active := activeOpsByApp[strings.TrimSpace(app.ID)]
		if len(active) == 0 {
			continue
		}
		op := active[0]
		if _, ok := seen[op.ID]; ok {
			continue
		}
		seen[op.ID] = struct{}{}
		blockers = append(blockers, model.OperationDiagnosisBlocker{
			OperationID: strings.TrimSpace(op.ID),
			AppID:       strings.TrimSpace(app.ID),
			AppName:     strings.TrimSpace(app.Name),
			Service:     service,
			Type:        strings.TrimSpace(op.Type),
			Status:      strings.TrimSpace(op.Status),
		})
	}
	return blockers
}

func diagnosisDetectPendingDependencyCycle(
	op model.Operation,
	app model.App,
	activeOpsByApp map[string][]model.Operation,
	appsByService map[string]model.App,
) []string {
	startService := diagnosisComposeService(op, app, app.ID != "")
	if startService == "" {
		return nil
	}

	candidateApps := make(map[string]diagnosisPendingService, len(appsByService))
	for service, candidateApp := range appsByService {
		active := activeOpsByApp[strings.TrimSpace(candidateApp.ID)]
		if len(active) == 0 {
			continue
		}
		candidateOp, ok := diagnosisPendingDeployCandidate(active)
		if !ok {
			continue
		}
		candidateApps[service] = diagnosisPendingService{
			App: candidateApp,
			Op:  candidateOp,
		}
	}
	if _, ok := candidateApps[startService]; !ok {
		candidateApps[startService] = diagnosisPendingService{App: app, Op: op}
	}

	var (
		path    []string
		onStack = map[string]int{}
	)
	var visit func(service string) []string
	visit = func(service string) []string {
		candidate, ok := candidateApps[service]
		if !ok {
			return nil
		}
		onStack[service] = len(path)
		path = append(path, service)
		for _, dependency := range policy.Dependencies(candidate.Op, candidate.App) {
			dependency = strings.TrimSpace(dependency)
			if dependency == "" || dependency == service {
				continue
			}
			if _, ok := candidateApps[dependency]; !ok {
				continue
			}
			if index, ok := onStack[dependency]; ok {
				cycle := append([]string(nil), path[index:]...)
				cycle = append(cycle, dependency)
				return cycle
			}
			if cycle := visit(dependency); len(cycle) > 0 {
				return cycle
			}
		}
		delete(onStack, service)
		path = path[:len(path)-1]
		return nil
	}

	return visit(startService)
}

type diagnosisPendingService struct {
	App model.App
	Op  model.Operation
}

func diagnosisPendingDeployCandidate(appOps []model.Operation) (model.Operation, bool) {
	if len(appOps) == 0 {
		return model.Operation{}, false
	}
	first := appOps[0]
	if first.Status != model.OperationStatusPending || first.Type != model.OperationTypeDeploy {
		return model.Operation{}, false
	}
	return first, true
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) == "" {
			continue
		}
		return strings.TrimSpace(value)
	}
	return ""
}
