package store

import (
	"context"
	"time"

	"fugue/internal/pgisolation"
)

// PostgresHandoff is a scheduling hint. Only the normal live policy checks
// and a matching, unexpired authorization may permit a mutation.
type PostgresHandoff struct{ ServiceID, TenantID, ClusterUID string }

func (s *Store) PendingPostgresHandoffs(ctx context.Context, now time.Time) ([]PostgresHandoff, error) {
	rows, err := s.db.QueryContext(ctx, `
 SELECT DISTINCT a.target_id,a.tenant_id,a.metadata_json->>'cluster_uid'
 FROM fugue_audit_events a
 WHERE a.created_at >= $1 AND a.created_at <= $2 AND a.action=$3
   AND a.target_type='backing_service' AND a.tenant_id IS NOT NULL
   AND a.metadata_json ? 'request_id' AND a.metadata_json->>'cluster_uid' <> ''
   AND NOT EXISTS (
     SELECT 1 FROM fugue_audit_events c
     WHERE c.metadata_json ? 'request_id'
       AND c.metadata_json->>'request_id'=a.metadata_json->>'request_id'
       AND c.target_id=a.target_id AND c.tenant_id=a.tenant_id AND c.action=$4
       AND c.created_at >= a.created_at)
 ORDER BY a.target_id LIMIT 16`, now.Add(-pgisolation.ApprovalLifetime), now, pgisolation.Authorize, pgisolation.Completed)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var pending []PostgresHandoff
	for rows.Next() {
		var hint PostgresHandoff
		if err := rows.Scan(&hint.ServiceID, &hint.TenantID, &hint.ClusterUID); err != nil {
			return nil, err
		}
		pending = append(pending, hint)
	}
	return pending, rows.Err()
}
