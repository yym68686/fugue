package store

import (
	"context"
	"database/sql"
	"time"

	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
)

// The stopped consumer is the operation lock. The backing service owns the
// physical binding and its storage entitlement beyond that consumer's life.
func (s *Store) adoptionService(ctx context.Context, tx *sql.Tx, app model.App, src sc.LegacySource, lock bool) (model.BackingService, error) {
	var zero model.BackingService
	if src.ServiceID == "" || app.Spec.PersistentStorage != nil || app.Spec.Postgres != nil || !app.HasServiceBinding(src.ServiceID) {
		return zero, sc.RevisionChanged()
	}
	v, err := s.pgGetBackingServiceTx(ctx, tx, src.ServiceID, lock)
	if err != nil {
		return zero, mapDBErr(err)
	}
	pg := v.Spec.Postgres
	if isDeletedBackingService(v) || !isManagedPostgresService(v) || v.OwnerAppID != "" || v.TenantID != app.TenantID || v.ProjectID != app.ProjectID || pg == nil ||
		pg.Instances != 1 || pg.SynchronousReplicas != 0 || pg.FailoverTargetRuntimeID != "" || pg.ServiceName != src.Cluster || pg.RuntimeID != app.Spec.RuntimeID ||
		(pg.PrimaryNodeName != "" && pg.PrimaryNodeName != src.Node) || pg.StorageClassName != sc.PostgresLegacyClass || src.Class != pg.StorageClassName ||
		pg.ServiceName+"-1" != src.Claim || sc.Digest(*pg) != src.ServiceHash {
		return zero, sc.RevisionChanged()
	}
	size, err := model.ParseStorageBytes(pg.StorageSize)
	if err != nil || size != src.Limit {
		return zero, sc.RevisionChanged()
	}
	if !pg.Suspended {
		return zero, sc.Reject("storage_writer_active", "PostgreSQL is not suspended", "stop the consumer and hibernate the database")
	}
	var exclusive bool
	err = tx.QueryRowContext(ctx, `SELECT count(*)=1 AND bool_and(app_id=$2 AND tenant_id=$3) FROM fugue_service_bindings WHERE service_id=$1`, v.ID, app.ID, app.TenantID).Scan(&exclusive)
	if err != nil {
		return zero, err
	}
	if !exclusive {
		return zero, sc.Unsupported("a single stopped consumer is required")
	}
	return v, nil
}

// Derive the only permitted service change from the original persisted spec.
// In particular credentials, image, database, endpoint and capacity survive.
func AdoptedPostgres(pg model.AppPostgresSpec, src sc.LegacySource, operation string) model.AppPostgresSpec {
	pg.EndpointServiceName = model.PostgresEndpointName(pg)
	pg.ServiceName = sc.PostgresTarget(operation)
	pg.PrimaryNodeName = src.Node
	pg.StorageClassName = sc.NodeElasticClass
	pg.Suspended = false
	return pg
}

func (s *Store) commitPostgresAdoption(ctx context.Context, tx *sql.Tx, app model.App, op model.Operation, proof StorageCutover) error {
	if proof.Legacy == nil || proof.Legacy.ServiceID != op.ServiceID || proof.Database == nil || proof.Database.SystemID != proof.Legacy.SystemID ||
		proof.Database.Primary != sc.PostgresTarget(op.ID)+"-1" || proof.Database.ClusterUID == "" || proof.Database.ClusterUID == proof.Legacy.OwnerUID ||
		proof.Database.EndpointUID != proof.Legacy.EndpointUID || proof.Database.PVC != proof.Target.PVC || proof.Database.Node != proof.Legacy.Node || proof.Database.PodUID == "" {
		return sc.RevisionChanged()
	}
	svc, err := s.adoptionService(ctx, tx, app, *proof.Legacy, true)
	if err != nil {
		return err
	}
	if _, _, _, err = s.pgAccrueTenantBillingTx(ctx, tx, app.TenantID, time.Now().UTC()); err != nil {
		return err
	}
	next := AdoptedPostgres(*svc.Spec.Postgres, *proof.Legacy, op.ID)
	svc.Spec.Postgres = &next
	now := time.Now().UTC()
	svc.UpdatedAt = now
	svc.CurrentRuntimeStartedAt, svc.CurrentRuntimeReadyAt = &now, &now
	if err = s.pgUpdateBackingServiceTx(ctx, tx, svc); err != nil {
		return err
	}
	return nil
}

type PostgresCutover struct {
	SystemID, Primary, ClusterUID, EndpointUID, PVC, Node, PodUID string
}
