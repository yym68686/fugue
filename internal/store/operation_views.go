package store

import (
	"context"
	"time"

	"fugue/internal/model"
	"fugue/internal/operationview/contract"
	"fugue/internal/store/operationread"
)

// OperationViews hands out only the Store-owned read capabilities. Do not
// embed Store or couple this adapter to a consumer's interface method set.
func (s *Store) OperationViews() operationViews {
	return operationViews{store: s}
}

type operationViews struct{ store *Store }

func (r operationViews) GetOperation(id string) (model.Operation, error) {
	return r.store.GetOperation(id)
}

// AppOperationSummary never loads the desired spec or source.
func (r operationViews) AppOperationSummary(ctx context.Context, tenant, app, id string) (model.Operation, error) {
	op, err := operationread.ScanProjection(r.store.db.QueryRowContext(ctx, `SELECT `+operationread.AliasedColumns(false)+` FROM fugue_operations o WHERE o.id=$1 AND o.app_id=$2 AND o.tenant_id=$3`, id, app, tenant), false)
	return op, mapDBErr(err)
}

func (r operationViews) GetApp(id string) (model.App, error) {
	return r.store.GetApp(id)
}

// QueuedDeployments resolves only the completed imports on the authorized page.
// Repeated receipts for one child are harmless. Different children are ambiguous.
func (r operationViews) QueuedDeployments(ctx context.Context, ids []string) (map[string]string, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	rows, err := r.store.db.QueryContext(ctx, `
SELECT parent.id, min(child.id)
FROM fugue_operations parent
JOIN fugue_operation_evidence e ON e.operation_id=parent.id AND e.tenant_id=parent.tenant_id AND e.app_id=parent.app_id
JOIN fugue_operations child ON child.id=e.payload_json->>'queued_deploy_operation_id' AND child.tenant_id=parent.tenant_id AND child.app_id=parent.app_id
WHERE parent.id=ANY($1::text[]) AND parent.type=$2 AND parent.status=$3 AND child.type=$4
 AND e.evidence_type='deploy_queued' AND e.source=$5
GROUP BY parent.id HAVING count(DISTINCT child.id)=1`, ids, model.OperationTypeImport, model.OperationStatusCompleted, model.OperationTypeDeploy, model.OperationEvidenceSourceImportController)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	links := make(map[string]string, len(ids))
	for rows.Next() {
		var parent, child string
		if err := rows.Scan(&parent, &child); err != nil {
			return nil, err
		}
		links[parent] = child
	}
	return links, rows.Err()
}

func (r operationViews) FirstDeployExecutionStarts(ctx context.Context, ids []string) (map[string]time.Time, error) {
	return r.store.FirstDeployExecutionStarts(ctx, ids)
}

func (r operationViews) ListOperationsFiltered(tenantID string, platformAdmin bool, filter contract.Filter) ([]model.Operation, error) {
	return r.store.ListOperationsFiltered(tenantID, platformAdmin, filter)
}

func (r operationViews) ListOperationSummariesFiltered(tenantID string, platformAdmin bool, filter contract.Filter) ([]model.Operation, error) {
	return r.store.ListOperationSummariesFiltered(tenantID, platformAdmin, filter)
}
