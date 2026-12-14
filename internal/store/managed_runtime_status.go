package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"fugue/internal/model"
)

type ManagedBackingServiceRuntimeStatus struct {
	ServiceID               string
	CurrentRuntimeStartedAt *time.Time
	CurrentRuntimeReadyAt   *time.Time
}

func (s *Store) SyncManagedAppRuntimeStatus(appID string, currentReleaseStartedAt, currentReleaseReadyAt *time.Time, services []ManagedBackingServiceRuntimeStatus) error {
	if strings.TrimSpace(appID) == "" {
		return ErrInvalidInput
	}
	return s.pgSyncManagedAppRuntimeStatus(appID, currentReleaseStartedAt, currentReleaseReadyAt, services, nil)
}

// SyncManagedAppObservedStatus publishes the Kubernetes-observed phase and
// replica count together with the serving timestamps.  Runtime timestamps
// alone are insufficient: a ManagedApp can remain serving while its CR status
// carries a recoverable controller warning.  Leaving the durable App status
// at "unknown" makes compose dependents treat a ready workload as unavailable.
func (s *Store) SyncManagedAppObservedStatus(appID, phase string, replicas int, message string, currentReleaseStartedAt, currentReleaseReadyAt *time.Time, services []ManagedBackingServiceRuntimeStatus) error {
	if strings.TrimSpace(appID) == "" {
		return ErrInvalidInput
	}
	if replicas < 0 {
		replicas = 0
	}
	normalizedPhase := strings.TrimSpace(strings.ToLower(phase))
	switch normalizedPhase {
	case "ready":
		normalizedPhase = "deployed"
	case "error":
		// A zero-downtime block preserves a proven serving replica while
		// recording the controller warning. Keep dependents routable.
		if replicas > 0 && currentReleaseReadyAt != nil {
			normalizedPhase = "deployed"
		} else {
			normalizedPhase = "failed"
		}
	case "pending":
		normalizedPhase = "deploying"
	case "progressing":
		normalizedPhase = "deploying"
	case "disabled", "deleting", "deployed", "deploying", "failed":
	default:
		normalizedPhase = "unknown"
	}
	observed := &model.AppStatus{Phase: normalizedPhase, CurrentReplicas: replicas, LastMessage: strings.TrimSpace(message)}
	return s.pgSyncManagedAppRuntimeStatus(appID, currentReleaseStartedAt, currentReleaseReadyAt, services, observed)
}

// A stop observation cannot supersede a concurrent resume, deletion or new
// operation. Keep release timestamps and failure history from the locked row.
func (s *Store) SyncTenantHeldAppStatus(snapshot model.App, phase string, replicas int, message string) error {
	if snapshot.Status.Phase == phase && snapshot.Status.CurrentReplicas == replicas && snapshot.Status.LastMessage == message {
		return nil
	}
	return s.withTx(15*time.Second, func(ctx context.Context, tx *sql.Tx) error {
		var held bool
		if err := tx.QueryRowContext(ctx, "SELECT status=$2 FROM fugue_tenants WHERE id=$1 FOR SHARE", snapshot.TenantID, model.TenantStatusAccessHeld).Scan(&held); err != nil || !held {
			return err
		}
		app, err := s.pgGetAppTx(ctx, tx, snapshot.ID, true)
		if err != nil {
			return mapDBErr(err)
		}
		if app.TenantID != snapshot.TenantID || isDeletedApp(app) || !app.UpdatedAt.Equal(snapshot.UpdatedAt) ||
			!app.Status.UpdatedAt.Equal(snapshot.Status.UpdatedAt) || app.Spec.Replicas != snapshot.Spec.Replicas {
			return nil
		}
		now := time.Now().UTC()
		app.Status.Phase = phase
		app.Status.CurrentReplicas = replicas
		app.Status.LastMessage = message
		app.Status.ObservedAt = &now
		app.Status.UpdatedAt = now
		return s.pgUpdateAppRuntimeStatusTx(ctx, tx, app)
	})
}

// Keep the phase, counts and release timestamps under the same row lock.
// A second unlocked status_json write could lose a concurrent operation result.
func (s *Store) pgSyncManagedAppRuntimeStatus(appID string, currentReleaseStartedAt, currentReleaseReadyAt *time.Time, services []ManagedBackingServiceRuntimeStatus, observed *model.AppStatus) error {
	return s.withTx(15*time.Second, func(ctx context.Context, tx *sql.Tx) error {

		app, err := s.pgGetAppTx(ctx, tx, appID, true)
		if err != nil {
			return mapDBErr(err)
		}
		now := time.Now().UTC()
		changed := syncAppReleaseRuntimeStatus(&app, currentReleaseStartedAt, currentReleaseReadyAt, now)
		if observed != nil && (app.Status.Phase != observed.Phase || app.Status.CurrentReplicas != observed.CurrentReplicas || app.Status.LastMessage != observed.LastMessage) {
			app.Status.Phase = observed.Phase
			app.Status.CurrentReplicas = observed.CurrentReplicas
			app.Status.LastMessage = observed.LastMessage
			app.Status.ObservedAt = &now
			app.Status.UpdatedAt = now
			changed = true
		}
		if changed {
			if err := s.pgUpdateAppRuntimeStatusTx(ctx, tx, app); err != nil {
				return err
			}
		}

		for _, serviceStatus := range services {
			if strings.TrimSpace(serviceStatus.ServiceID) == "" {
				continue
			}
			service, err := s.pgGetBackingServiceTx(ctx, tx, serviceStatus.ServiceID, true)
			if err != nil {
				if errors.Is(mapDBErr(err), ErrNotFound) || errors.Is(err, sql.ErrNoRows) {
					continue
				}
				return mapDBErr(err)
			}
			if syncBackingServiceRuntimeStatus(&service, serviceStatus.CurrentRuntimeStartedAt, serviceStatus.CurrentRuntimeReadyAt, now) {
				if err := s.pgUpdateBackingServiceRuntimeStatusTx(ctx, tx, service); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func (s *Store) pgUpdateAppRuntimeStatusTx(ctx context.Context, tx *sql.Tx, app model.App) error {
	statusJSON, err := marshalJSON(app.Status)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_apps
SET status_json = $2,
	updated_at = $3
WHERE id = $1
`, app.ID, statusJSON, app.UpdatedAt); err != nil {
		return err
	}
	return nil
}

func (s *Store) pgUpdateBackingServiceRuntimeStatusTx(ctx context.Context, tx *sql.Tx, service model.BackingService) error {
	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_backing_services
SET current_runtime_started_at = $2,
	current_runtime_ready_at = $3,
	updated_at = $4
WHERE id = $1
`, service.ID, service.CurrentRuntimeStartedAt, service.CurrentRuntimeReadyAt, service.UpdatedAt); err != nil {
		return err
	}
	return nil
}

func syncAppReleaseRuntimeStatus(app *model.App, currentReleaseStartedAt, currentReleaseReadyAt *time.Time, now time.Time) bool {
	if app == nil {
		return false
	}
	changed := false
	if !runtimeTimestampEqual(app.Status.CurrentReleaseStartedAt, currentReleaseStartedAt) {
		app.Status.CurrentReleaseStartedAt = cloneRuntimeTimestamp(currentReleaseStartedAt)
		changed = true
	}
	if !runtimeTimestampEqual(app.Status.CurrentReleaseReadyAt, currentReleaseReadyAt) {
		app.Status.CurrentReleaseReadyAt = cloneRuntimeTimestamp(currentReleaseReadyAt)
		changed = true
	}
	if !changed {
		return false
	}
	app.Status.UpdatedAt = now
	app.UpdatedAt = now
	return true
}

func syncBackingServiceRuntimeStatus(service *model.BackingService, currentRuntimeStartedAt, currentRuntimeReadyAt *time.Time, now time.Time) bool {
	if service == nil {
		return false
	}
	changed := false
	if !runtimeTimestampEqual(service.CurrentRuntimeStartedAt, currentRuntimeStartedAt) {
		service.CurrentRuntimeStartedAt = cloneRuntimeTimestamp(currentRuntimeStartedAt)
		changed = true
	}
	if !runtimeTimestampEqual(service.CurrentRuntimeReadyAt, currentRuntimeReadyAt) {
		service.CurrentRuntimeReadyAt = cloneRuntimeTimestamp(currentRuntimeReadyAt)
		changed = true
	}
	if !changed {
		return false
	}
	service.UpdatedAt = now
	return true
}

func cloneRuntimeTimestamp(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	cloned := value.UTC()
	return &cloned
}

func runtimeTimestampEqual(left, right *time.Time) bool {
	switch {
	case left == nil && right == nil:
		return true
	case left == nil || right == nil:
		return false
	default:
		return left.UTC().Equal(right.UTC())
	}
}
