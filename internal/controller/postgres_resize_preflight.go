package controller

import (
	"context"
	"fmt"
	"time"

	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/store"
)

type managedPostgresResizePreflightProbeFunc func(context.Context, *kubeClient, string, model.AppPostgresSpec, managedPostgresResizeSnapshot) error

func (s *Service) queueAutomaticPostgresResize(ctx context.Context, client *kubeClient, snapshot managedPostgresResizeSnapshot, path string, op model.Operation) (model.Operation, store.OperationCreateResult, error) {
	namespace := runtime.NamespaceForTenant(op.TenantID)
	probe := s.managedPostgresResizePreflightProbe
	if probe == nil {
		probe = probeManagedPostgresResizeDatabase
	}
	return s.Store.CreateAutomaticPostgresResize(op, path, managedPostgresResizeProcessIdentity(snapshot), func(txCtx context.Context, postgres model.AppPostgresSpec) (string, error) {
		// The store locks the current service configuration; verify the live
		// primary and resource envelope again before admitting its resize.
		callCtx, cancel := context.WithTimeout(txCtx, 8*time.Second)
		stop := context.AfterFunc(ctx, cancel)
		defer func() { stop(); cancel() }()
		if err := ctx.Err(); err != nil {
			return "", err
		}
		validate := func() (managedPostgresResizeSnapshot, string) {
			live, err := observeManagedPostgresResizeSnapshot(callCtx, client, namespace, postgres.ServiceName)
			if err != nil || validateManagedPostgresResizeLiveIdentity(namespace, postgres.ServiceName, live.Cluster, live.Observation, false) != nil ||
				live.Cluster.Spec.Instances != 1 ||
				live.Cluster.Metadata.Labels[runtime.FugueLabelBackingServiceID] != op.ServiceID ||
				managedPostgresResizeProcessIdentity(live) != managedPostgresResizeProcessIdentity(snapshot) {
				return live, "primary_identity_unverified"
			}
			if !managedPostgresResizeResourcesEqual(live.Observation.DesiredResources, snapshot.Observation.DesiredResources) ||
				live.Observation.ActualResources == nil ||
				!managedPostgresResizeResourcesEqual(*live.Observation.ActualResources, live.Observation.DesiredResources) {
				// Resource convergence is not a shared SQL prerequisite.
				return live, "resources_changed"
			}
			return live, ""
		}
		live, reason := validate()
		if reason == "" {
			var err error
			switch path {
			case store.PostgresResizeProbeDirect:
				err = probe(callCtx, client, namespace, postgres, live)
			case store.PostgresResizeProbeSocket:
				err = probeManagedPostgresAutoCPULimit(callCtx, client, live)
			default:
				return "", fmt.Errorf("unknown PostgreSQL resize probe path")
			}
			if err != nil {
				reason = "primary_database_probe_failed"
			} else {
				_, reason = validate()
			}
		}
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if err := txCtx.Err(); err != nil {
			return "", err
		}
		if callCtx.Err() != nil {
			reason = "primary_database_probe_timed_out"
		}
		if reason == "resources_changed" {
			return "", store.ErrConflict
		}
		if reason != "" && s.Logger != nil {
			s.Logger.Printf("automatic PostgreSQL resize blocked service=%s path=%s reason=%s", op.ServiceID, path, reason)
		}
		return reason, nil
	})
}
