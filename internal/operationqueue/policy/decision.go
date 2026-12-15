// Package policy evaluates a queue snapshot without reading or changing the store.
package policy

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/operationqueue/topology"
)

type Lane string

const (
	ForegroundImport   Lane = "foreground-import"
	ForegroundActivate Lane = "foreground-activate"
	GitHubSyncImport   Lane = "github-sync-import"
	GitHubSyncActivate Lane = "github-sync-activate"
	CPURequestRestore  Lane = "cpu-request-restore"
)

func (lane Lane) String() string { return string(lane) }

func LaneFor(op model.Operation) Lane {
	if model.IsAppInPlaceResize(op.Type) && op.RequestedByType == model.ActorTypeSystem {
		switch op.RequestedByID {
		case "app-cpu-resize-reconcile", "app-memory-resize-reconcile", model.AppMemoryLimitRestoreActor:
			return CPURequestRestore
		}
	}
	switch strings.TrimSpace(op.RequestedByID) {
	case model.OperationRequestedByGitHubSyncController, model.OperationRequestedByImageTracking:
		if op.Type == model.OperationTypeImport {
			return GitHubSyncImport
		}
		return GitHubSyncActivate
	}
	if op.Type == model.OperationTypeImport {
		return ForegroundImport
	}
	return ForegroundActivate
}

// ClaimTurnBlockers includes earlier requests across lanes and every running
// or agent-owned attempt on this app, even if that attempt started later.
func ClaimTurnBlockers(op model.Operation, appOps []model.Operation) []model.Operation {
	var blockers []model.Operation
	for _, other := range appOps {
		if other.ID == op.ID {
			continue
		}
		switch other.Status {
		case model.OperationStatusRunning, model.OperationStatusWaitingAgent:
			blockers = append(blockers, other)
		case model.OperationStatusPending:
			if Before(other, op) {
				blockers = append(blockers, other)
			}
		}
	}
	return blockers
}

type Reason uint8

const (
	Ready Reason = iota
	RetryWait
	AppBusy
	Superseded
	Unknown
	DependencyMissing
	DependencyActive
	DependencyUnavailable
	DependencyUnhealthy
	RevisionPending
	RevisionUnavailable
)

// A failure is terminal before claim. An active dependency or a pending
// revision waits for a fresh snapshot without consuming an execution attempt.
type Decision struct {
	Reason     Reason
	Dependency string
	AppID      string
	Failure    string
}

// appTurn is the constant-size part of an app's arbitration state. Only
// explanations expand individual blockers. A later agent still owns the app.
type appTurn struct {
	first    *model.Operation
	occupied bool
	deletion *model.Operation
}

type Snapshot struct {
	turns             map[string]appTurn
	ActiveByApp       map[string][]model.Operation
	AppsByID          map[string]model.App
	ServicesByProject map[string]map[string]model.App
}

func NewSnapshot(ops []model.Operation, apps []model.App) Snapshot {
	byID, services := indexAppsForPendingOperations(apps)
	s := Snapshot{ActiveByApp: make(map[string][]model.Operation), turns: make(map[string]appTurn), AppsByID: byID, ServicesByProject: services}
	for i := range ops {
		op := &ops[i]
		s.ActiveByApp[op.AppID] = append(s.ActiveByApp[op.AppID], *op)
		turn := s.turns[op.AppID]
		switch op.Status {
		case model.OperationStatusRunning, model.OperationStatusWaitingAgent:
			turn.occupied = true
		case model.OperationStatusPending:
			if turn.first == nil || Before(*op, *turn.first) {
				turn.first = op
			}
		}
		if op.Type == model.OperationTypeDelete && (turn.deletion == nil || Before(*turn.deletion, *op)) {
			turn.deletion = op
		}
		s.turns[op.AppID] = turn
	}
	return s
}

func (s Snapshot) SupersededByDeletion(op model.Operation) bool {
	deletion := s.turns[op.AppID].deletion
	return deletion != nil && op.Type == model.OperationTypeDeploy && (op.Status == model.OperationStatusPending || op.Status == model.OperationStatusRunning) && !deletion.CreatedAt.Before(op.CreatedAt)
}

// Evaluate is shared by workers and read-only explanations. The caller selects
// the lane and scopes visibility. Only a locked Store transition grants ownership.
func (s Snapshot) Evaluate(op model.Operation, now time.Time) Decision {
	if turn := s.EvaluateTurn(op, now); turn.Reason != Ready {
		return turn
	}
	if app, ok := s.AppsByID[op.AppID]; ok && op.Type == model.OperationTypeDeploy {
		return s.EvaluateDependencies(op, app, now)
	}
	return Decision{}
}

// EvaluateTurn needs no project metadata. Check the persisted retry deadline
// and every lane's ownership before loading deployment dependencies.
func (s Snapshot) EvaluateTurn(op model.Operation, now time.Time) Decision {
	if op.Status != model.OperationStatusPending {
		return Decision{Reason: Unknown}
	}
	if s.SupersededByDeletion(op) {
		return Decision{Reason: Superseded}
	}
	if !RetryReady(op, now) {
		return Decision{Reason: RetryWait}
	}
	turn := s.turns[op.AppID]
	if turn.first == nil {
		return Decision{Reason: Unknown}
	}
	if turn.occupied || turn.first.ID != op.ID {
		return Decision{Reason: AppBusy}
	}
	return Decision{}
}

func deploySpec(op model.Operation, app model.App) model.AppSpec {
	if op.DesiredSpec != nil {
		return *op.DesiredSpec
	}
	return app.Spec
}

func (s *Snapshot) SetApps(apps []model.App) {
	s.AppsByID, s.ServicesByProject = indexAppsForPendingOperations(apps)
}

func BoundTopology(op model.Operation, app model.App) bool {
	checks := deploySpec(op, app).ComposeRuntime
	return checks != nil && checks.GitHubTopologyManaged
}

func NeedsProject(op model.Operation, app model.App) bool {
	if op.Type != model.OperationTypeDeploy {
		return false
	}
	checks := deploySpec(op, app).ComposeRuntime
	return len(Dependencies(op, app)) > 0 || (checks != nil && checks.GitHubTopologyManaged && op.RequestedByID == model.OperationRequestedByGitHubSyncController)
}

func (s Snapshot) EvaluateDependencies(op model.Operation, app model.App, now time.Time) Decision {
	spec := deploySpec(op, app)
	checks := spec.ComposeRuntime
	bound := BoundTopology(op, app)
	if bound && op.RequestedByID == model.OperationRequestedByGitHubSyncController {
		name, failure := topology.GitHubActivationBlocker(op, app, checks, s.ActiveByApp, s.AppsByID, now)
		if failure != "" {
			return Decision{Reason: RevisionUnavailable, Dependency: name, Failure: failure}
		}
		if name != "" {
			return Decision{Reason: RevisionPending, Dependency: name, AppID: checks.GitHubDependencyApps[name]}
		}
		return Decision{}
	}
	services := s.ServicesByProject[strings.TrimSpace(app.ProjectID)]
	for _, raw := range Dependencies(op, app) {
		name := strings.TrimSpace(raw)
		if name == "" {
			continue
		}
		provider, ok := services[name]
		if bound {
			provider, ok = topology.BoundDependency(app, spec, name, s.AppsByID)
		}
		if !ok || provider.TenantID != app.TenantID {
			return Decision{Reason: DependencyMissing, Dependency: name, Failure: missingComposeDependencyMessage(op, app, name)}
		}
		if provider.ID == app.ID {
			continue
		}
		if len(s.ActiveByApp[provider.ID]) > 0 {
			return Decision{Reason: DependencyActive, Dependency: name, AppID: provider.ID}
		}
		if !strings.EqualFold(strings.TrimSpace(provider.Status.Phase), "deployed") {
			return Decision{Reason: DependencyUnavailable, Dependency: name, AppID: provider.ID, Failure: unavailableComposeDependencyMessage(op, app, name, provider)}
		}
		if checks != nil && slices.Contains(checks.HealthyServices, name) {
			upstream := provider.Spec.ComposeRuntime
			if upstream == nil || upstream.Readiness == nil || provider.Status.CurrentReplicas <= 0 || (bound && provider.Status.CurrentReleaseReadyAt == nil) {
				return Decision{Reason: DependencyUnhealthy, Dependency: name, AppID: provider.ID, Failure: fmt.Sprintf("compose dependency %q for service %q has no deployed healthy replica with a topology readiness check", name, composeServiceNameForOperation(op, app))}
			}
		}
	}
	return Decision{}
}

func RetryReady(op model.Operation, now time.Time) bool {
	return op.RetryAt == nil || !now.Before(*op.RetryAt)
}

func indexAppsForPendingOperations(apps []model.App) (map[string]model.App, map[string]map[string]model.App) {
	appsByID := make(map[string]model.App, len(apps))
	composeAppsByProject := make(map[string]map[string]model.App)
	for _, app := range apps {
		appsByID[app.ID] = app
		if app.Source == nil {
			continue
		}
		projectID := strings.TrimSpace(app.ProjectID)
		composeService := strings.TrimSpace(app.Source.ComposeService)
		if projectID == "" || composeService == "" {
			continue
		}
		projectApps := composeAppsByProject[projectID]
		if projectApps == nil {
			projectApps = make(map[string]model.App)
			composeAppsByProject[projectID] = projectApps
		}
		projectApps[composeService] = app
	}
	return appsByID, composeAppsByProject
}

func Dependencies(op model.Operation, app model.App) []string {
	if op.DesiredSource != nil {
		return op.DesiredSource.ComposeDependsOn
	}
	if app.Source != nil && len(app.Source.ComposeDependsOn) > 0 {
		return app.Source.ComposeDependsOn
	}
	return nil
}

func Before(left, right model.Operation) bool {
	if left.CreatedAt.Equal(right.CreatedAt) {
		return left.ID < right.ID
	}
	return left.CreatedAt.Before(right.CreatedAt)
}

func composeServiceNameForOperation(op model.Operation, app model.App) string {
	if op.DesiredSource != nil {
		if service := strings.TrimSpace(op.DesiredSource.ComposeService); service != "" {
			return service
		}
	}
	if app.Source != nil {
		if service := strings.TrimSpace(app.Source.ComposeService); service != "" {
			return service
		}
	}
	return strings.TrimSpace(app.Name)
}

func missingComposeDependencyMessage(op model.Operation, app model.App, dependency string) string {
	service := composeServiceNameForOperation(op, app)
	if service == "" {
		return fmt.Sprintf("compose dependency %q is missing from the project", dependency)
	}
	return fmt.Sprintf("compose dependency %q for service %q is missing from the project", dependency, service)
}

func unavailableComposeDependencyMessage(op model.Operation, app model.App, dependency string, dependencyApp model.App) string {
	service := composeServiceNameForOperation(op, app)
	phase := strings.TrimSpace(dependencyApp.Status.Phase)
	if phase == "" {
		phase = "unknown"
	}
	message := strings.TrimSpace(dependencyApp.Status.LastMessage)

	base := fmt.Sprintf("compose dependency %q", dependency)
	if service != "" {
		base = fmt.Sprintf("%s for service %q", base, service)
	}
	base = fmt.Sprintf("%s cannot proceed because app %q is %q", base, strings.TrimSpace(dependencyApp.Name), phase)
	if message == "" {
		return base
	}
	return fmt.Sprintf("%s: %s", base, message)
}
