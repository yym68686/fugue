package productioncontrol

import (
	"context"
	"database/sql"
	"errors"
	"net/netip"
	"time"
)

const (
	TLSIssuerResource         = "maintenance/tls-issuer-writer"
	TLSIssuerReleaseComponent = "tls-issuer"
	TLSIssuerAPIDraining      = "api_writer_leases_present"
	TLSIssuerAPIDrained       = "api_writer_leases_drained"
	TLSIssuerWorkerFenced     = "worker_writer_fenced"
)

type TLSIssuerProvider struct {
	SystemID string `json:"systemId"`
	Database string `json:"database"`
	Role     string `json:"role"`
}

func (p TLSIssuerProvider) Validate() error {
	if !validPostgresObservationIdentity(p.SystemID, p.Database, p.Role) {
		return errors.New("invalid TLS issuer observer")
	}
	return nil
}

type TLSIssuerObservation struct {
	Provider         TLSIssuerProvider `json:"provider"`
	Resource         string            `json:"resource"`
	State            string            `json:"state"`
	Owner            string            `json:"owner"`
	PolicyGeneration int64             `json:"policyGeneration"`
	TransferUnix     *int64            `json:"transferUnix"`
	Fenced           bool              `json:"fenced"`
}

const tlsIssuerObserverIdentity = `
SELECT NOT pg_catalog.pg_is_in_recovery()
  AND control.system_identifier::text = $1 AND pg_catalog.current_database() = $2
  AND current_user = $3 AND session_user = current_user
  AND r.rolcanlogin AND NOT (r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolbypassrls OR r.rolreplication)
  AND NOT EXISTS (SELECT FROM pg_catalog.pg_auth_members m WHERE r.oid IN (m.member, m.roleid))
  AND NOT pg_catalog.has_database_privilege(r.oid, pg_catalog.current_database(), 'CREATE')
  AND NOT pg_catalog.has_schema_privilege(r.oid, 'fugue_tls_issuer', 'CREATE')
  AND NOT pg_catalog.has_schema_privilege(r.oid, 'public', 'CREATE')
  AND EXISTS (
    SELECT FROM pg_catalog.pg_class v JOIN pg_catalog.pg_namespace n ON n.oid=v.relnamespace
    JOIN pg_catalog.pg_roles o ON o.oid=n.nspowner AND o.oid=v.relowner
    JOIN pg_catalog.pg_class m ON m.oid=pg_catalog.to_regclass('public.fugue_meta') AND m.relowner=o.oid
    WHERE v.oid=pg_catalog.to_regclass('fugue_tls_issuer.writer_observation_v1')
      AND v.relkind='v' AND o.rolsuper AND v.reloptions @> ARRAY['security_barrier=true']
  )
  AND NOT EXISTS (
    SELECT FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace
    WHERE n.nspname='fugue_tls_issuer' AND pg_catalog.has_function_privilege(r.oid,p.oid,'EXECUTE')
      AND NOT (p.oid IS NOT DISTINCT FROM pg_catalog.to_regprocedure('fugue_tls_issuer.worker_peer_observation_v1(inet)')
        AND p.prosecdef AND p.proowner=n.nspowner AND p.prorettype='pg_catalog.bool'::pg_catalog.regtype)
  )
  AND NOT EXISTS (
    SELECT FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
    WHERE c.relkind IN ('r','p','v') AND (n.nspname='fugue_tls_issuer'
        OR (n.nspname='public' AND c.relname IN ('fugue_meta','fugue_app_domains','fugue_apps',
          'fugue_dns_acme_challenges','fugue_dns_zones','fugue_edge_tls_certificates')))
      AND (c.relowner=r.oid OR pg_catalog.has_any_column_privilege(r.oid,c.oid,'INSERT,UPDATE,REFERENCES')
        OR pg_catalog.has_table_privilege(r.oid,c.oid,'DELETE,TRUNCATE,TRIGGER')
        OR (c.oid<>pg_catalog.to_regclass('fugue_tls_issuer.writer_observation_v1')
          AND pg_catalog.has_any_column_privilege(r.oid,c.oid,'SELECT')))
  )
FROM pg_catalog.pg_roles r CROSS JOIN pg_catalog.pg_control_system() control WHERE r.rolname=current_user`

// Observe verifies the persisted TLS issuer boundary. The lease check is a
// read-only snapshot. The transfer transaction must still acquire the writer
// lock and verify the leases again, and the worker rollout needs its own proof.
func (p TLSIssuerProvider) Observe(ctx context.Context, db *sql.DB) (TLSIssuerObservation, error) {
	return p.observe(ctx, db, netip.Addr{})
}

// ObserveWorker verifies the authority and the dedicated Worker's TCP peer
// against the same PostgreSQL primary and read-only snapshot.
func (p TLSIssuerProvider) ObserveWorker(ctx context.Context, db *sql.DB, peer netip.Addr) (TLSIssuerObservation, error) {
	if !peer.IsValid() || peer.IsUnspecified() || peer.IsMulticast() || peer.Zone() != "" {
		return TLSIssuerObservation{}, errors.New("TLS issuer observation requires a direct Worker IP")
	}
	return p.observe(ctx, db, peer.Unmap())
}

func (p TLSIssuerProvider) observe(ctx context.Context, db *sql.DB, peer netip.Addr) (TLSIssuerObservation, error) {
	if db == nil || p.Validate() != nil {
		return TLSIssuerObservation{}, errors.New("invalid TLS issuer observer")
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return TLSIssuerObservation{}, errors.New("TLS issuer observation could not open a read-only transaction")
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `SET LOCAL search_path = pg_catalog, pg_temp; SET LOCAL row_security = off`); err != nil {
		return TLSIssuerObservation{}, errors.New("TLS issuer observation could not pin database settings")
	}
	var matched bool
	if err := tx.QueryRowContext(ctx, tlsIssuerObserverIdentity, p.SystemID, p.Database, p.Role).Scan(&matched); err != nil || !matched {
		return TLSIssuerObservation{}, errors.New("TLS issuer observer identity, privileges or PostgreSQL primary did not match")
	}
	result := TLSIssuerObservation{Provider: p, Resource: TLSIssuerResource}
	var boundaryIntact bool
	var drained sql.NullBool
	err = tx.QueryRowContext(ctx, `SELECT writer,policy_generation,transfer_unix,fenced,
		api_transfer_boundary_intact,api_leases_drained
		FROM fugue_tls_issuer.writer_observation_v1`).Scan(&result.Owner, &result.PolicyGeneration,
		&result.TransferUnix, &result.Fenced, &boundaryIntact, &drained)
	if err != nil {
		return TLSIssuerObservation{}, errors.New("TLS issuer boundary projection was not readable")
	}
	if result.PolicyGeneration < 1 {
		return TLSIssuerObservation{}, errors.New("TLS issuer policy generation is missing or invalid")
	}
	switch {
	case result.Owner == "api" && !result.Fenced && boundaryIntact && drained.Valid:
		result.State = TLSIssuerAPIDraining
		if drained.Bool {
			result.State = TLSIssuerAPIDrained
		}
	case result.Owner == "worker" && result.Fenced && !boundaryIntact && !drained.Valid &&
		result.TransferUnix != nil && *result.TransferUnix > 0:
		result.State = TLSIssuerWorkerFenced
	default:
		return TLSIssuerObservation{}, errors.New("TLS issuer owner, transfer checkpoint or fences are inconsistent")
	}
	if peer.IsValid() {
		if result.State != TLSIssuerWorkerFenced {
			return TLSIssuerObservation{}, errors.New("TLS issuer is not the fenced PostgreSQL writer")
		}
		var connected bool
		err := tx.QueryRowContext(ctx, `SELECT fugue_tls_issuer.worker_peer_observation_v1($1::text::inet)`, peer.String()).Scan(&connected)
		if err != nil || !connected {
			return TLSIssuerObservation{}, errors.New("the enrolled PostgreSQL primary cannot see the exact TLS issuer Worker peer")
		}
	}
	if err := tx.Commit(); err != nil {
		return TLSIssuerObservation{}, errors.New("TLS issuer observation did not finish")
	}
	return result, nil
}
