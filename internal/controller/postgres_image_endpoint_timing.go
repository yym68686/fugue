package controller

import (
	"context"
	"errors"
	"net"
	"net/url"
	"time"

	"fugue/internal/model"
	"fugue/internal/pgimage"
	"fugue/internal/pgimage/migration"

	"github.com/jackc/pgx/v5"
)

var errImageMigrationEndpointIdentity = errors.New("stable database Service identity is unavailable")

func (s *Service) observeImageEndpoint(ctx context.Context, op model.Operation, c *kubeClient, w postgresImageWitness, postgres model.AppPostgresSpec, resuming bool) migration.EndpointTiming {
	var probe func(context.Context) bool
	if !resuming {
		// Resolve the stable endpoint before any Cluster mutation. The sampler
		// takes a fresh baseline at cutover after the temporary policy loads.
		if endpoint, err := imageMigrationEndpoint(ctx, c, w, postgres); err == nil {
			probe = func(ctx context.Context) bool { return probeImageMigrationEndpoint(ctx, endpoint) }
		}
	}
	return migration.ObserveEndpoint(ctx, resuming, probe, func(observation migration.EndpointObservation) {
		status, fields := observation.Evidence()
		_, _ = s.Store.RecordOperationEvidence(model.OperationEvidence{
			TenantID: op.TenantID, AppID: op.AppID, OperationID: op.ID,
			Type: pgimage.EndpointTimingEvidence, Summary: "Stable database Service SQL probe: " + status,
			PayloadVersion: 1, Payload: fields,
		})
	})
}

func imageMigrationEndpoint(ctx context.Context, c *kubeClient, w postgresImageWitness, postgres model.AppPostgresSpec) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	service, err := c.imageMigrationObject(ctx, "/api/v1/namespaces/"+url.PathEscape(w.Namespace)+"/services/"+url.PathEscape(model.PostgresEndpointName(postgres)))
	if err != nil {
		return "", err
	}
	spec := imageObject(service["spec"])
	selector := imageObject(spec["selector"])
	address := imageString(spec, "clusterIP")
	if net.ParseIP(address) == nil || imageString(imageObject(service["metadata"]), "uid") == "" ||
		len(selector) != 2 || selector[cloudNativePGClusterLabel] != w.Cluster || selector[cloudNativePGInstanceRoleLabel] != "primary" {
		return "", errImageMigrationEndpointIdentity
	}
	// This is the same cluster Service VIP as the consumer's DNS name.
	// Require encryption, and never emit the URL or its credentials.
	u, err := url.Parse(managedPostgresResizeDatabaseURL(address, postgres))
	if err != nil {
		return "", errImageMigrationEndpointIdentity
	}
	q := u.Query()
	q.Set("sslmode", "require")
	q.Set("application_name", "fugue-postgres-image-migration-probe")
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func probeImageMigrationEndpoint(ctx context.Context, endpoint string) bool {
	probe, cancel := context.WithTimeout(ctx, 850*time.Millisecond)
	defer cancel()
	conn, err := pgx.Connect(probe, endpoint)
	if err != nil {
		return false
	}
	defer func() { _ = conn.Close(probe) }()
	var writable bool
	return conn.QueryRow(probe, "SELECT NOT pg_is_in_recovery() AND current_setting('transaction_read_only') = 'off'").Scan(&writable) == nil && writable
}
