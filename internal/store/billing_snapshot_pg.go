package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	"fugue/internal/model"
)

const billingSnapshotInputsSQL = `
SELECT jsonb_build_object(
  'resource_commitments', COALESCE((SELECT jsonb_object_agg(tenant_id,to_jsonb(capacity)) FROM (` + resourceCommitmentsSQL + `) capacity),'{}'::jsonb),
  'tenants', COALESCE((SELECT jsonb_agg(jsonb_build_object('id', id)) FROM fugue_tenants WHERE id = ANY($1::text[])), '[]'::jsonb),
  'apps', COALESCE((SELECT jsonb_agg(to_jsonb(a) ORDER BY a.created_at) FROM (
    SELECT id, tenant_id, project_id, name, description,
      CASE WHEN jsonb_typeof(spec_json) = 'object' THEN
        (spec_json - ARRAY['env','files','generated_env','command','args']) ||
        CASE WHEN jsonb_typeof(spec_json#>'{persistent_storage,mounts}') = 'array' THEN
          jsonb_build_object('persistent_storage', (spec_json->'persistent_storage') ||
            jsonb_build_object('mounts', COALESCE((
              SELECT jsonb_agg(CASE WHEN jsonb_typeof(mount) = 'object' THEN mount - 'seed_content' ELSE mount END ORDER BY ordinal)
              FROM jsonb_array_elements(spec_json#>'{persistent_storage,mounts}') WITH ORDINALITY AS mounts(mount, ordinal)
            ), '[]'::jsonb)))
        ELSE '{}'::jsonb END
      ELSE spec_json END AS spec,
      CASE WHEN jsonb_typeof(status_json) = 'object' THEN
        (status_json - ARRAY['last_message','source_sync']) ||
        CASE WHEN jsonb_typeof(status_json->'last_failed_operation') = 'object' THEN
          jsonb_build_object('last_failed_operation', (status_json->'last_failed_operation') - ARRAY['error_message','result_message'])
        ELSE '{}'::jsonb END
      ELSE status_json END || jsonb_build_object('recovery_capacity_reserved', EXISTS(SELECT 1 FROM fugue_app_recoveries r WHERE r.app_id=fugue_apps.id AND r.active)) AS status, created_at, updated_at
    FROM fugue_apps WHERE COALESCE(lower(btrim(status_json->>'phase')), '') <> 'deleted' AND tenant_id = ANY($1::text[])
  ) a), '[]'::jsonb),
  'backing_services', COALESCE((SELECT jsonb_agg(to_jsonb(s) ORDER BY s.created_at) FROM (
    SELECT b.id, b.tenant_id, b.project_id, b.owner_app_id, b.name, b.description, b.type, b.provisioner, b.status,
      CASE WHEN p.stopped_at IS NOT NULL AND b.spec_json ? 'postgres'
        THEN jsonb_set(b.spec_json,'{postgres,suspended}','true'::jsonb)
        ELSE b.spec_json END AS spec,
      b.current_runtime_started_at, b.current_runtime_ready_at, b.created_at, b.updated_at
    FROM fugue_backing_services b
    LEFT JOIN fugue_billing_workload_pauses p ON p.workload_id=b.id AND p.tenant_id=b.tenant_id AND p.kind='postgres'
    WHERE b.tenant_id = ANY($1::text[])
  ) s), '[]'::jsonb),
  'service_bindings', COALESCE((SELECT jsonb_agg(to_jsonb(b) ORDER BY b.created_at) FROM (
    SELECT id, tenant_id, app_id, service_id, alias, env_json AS env, created_at, updated_at
    FROM fugue_service_bindings WHERE tenant_id = ANY($1::text[])
  ) b), '[]'::jsonb),
  'runtimes', COALESCE((SELECT jsonb_agg(to_jsonb(r) ORDER BY r.created_at) FROM (
    SELECT id, tenant_id, name, type, access_mode, public_offer_json AS public_offer, created_at, updated_at
    FROM fugue_runtimes
  ) r), '[]'::jsonb),
  'billing_events', COALESCE((SELECT jsonb_agg(to_jsonb(e)) FROM unnest($1::text[]) AS requested(tenant_id)
    CROSS JOIN LATERAL (
      SELECT id, tenant_id, type, amount_microcents, balance_after_microcents, metadata_json AS metadata, created_at
      FROM fugue_billing_events WHERE tenant_id = requested.tenant_id
      ORDER BY created_at DESC, id DESC LIMIT $2
    ) e), '[]'::jsonb)
)`

// The billing snapshot is read inside the ledger transaction. Combining its
// independent relations avoids six inter-region round trips without caching
// balances or changing the transaction's repeatable-read snapshot.
func (s *Store) pgLoadBillingSummaryInputsTx(ctx context.Context, tx *sql.Tx, ids []string) (storeProjection, error) {
	var raw []byte
	err := tx.QueryRowContext(ctx, billingSnapshotInputsSQL, ids, billingHistoryLimit).Scan(&raw)
	if err != nil {
		return storeProjection{}, fmt.Errorf("read billing snapshot inputs: %w", err)
	}
	var inputs struct {
		ResourceCommitments map[string]resourceLedger  `json:"resource_commitments"`
		Tenants             []model.Tenant             `json:"tenants"`
		Apps                []model.App                `json:"apps"`
		BackingServices     []model.BackingService     `json:"backing_services"`
		ServiceBindings     []model.ServiceBinding     `json:"service_bindings"`
		Runtimes            []model.Runtime            `json:"runtimes"`
		BillingEvents       []model.TenantBillingEvent `json:"billing_events"`
	}
	if err := json.Unmarshal(raw, &inputs); err != nil {
		return storeProjection{}, fmt.Errorf("decode billing snapshot inputs: %w", err)
	}
	state := storeProjection{
		Tenants: inputs.Tenants, Apps: inputs.Apps, BackingServices: inputs.BackingServices,
		ServiceBindings: inputs.ServiceBindings, Runtimes: inputs.Runtimes, BillingEvents: inputs.BillingEvents,
	}
	state.applyResourceLedger(inputs.ResourceCommitments)
	for i := range state.Apps {
		model.ApplyAppSpecDefaults(&state.Apps[i].Spec)
	}
	for i := range state.Runtimes {
		runtime := &state.Runtimes[i]
		runtime.AccessMode = normalizeRuntimeAccessMode(runtime.Type, runtime.AccessMode)
		offer := model.RuntimePublicOffer{}
		if runtime.PublicOffer != nil {
			offer = *runtime.PublicOffer
		}
		offer.PriceBook = normalizeRuntimePublicOfferPriceBook(offer.PriceBook)
		runtime.PublicOffer = &offer
	}
	return state, nil
}
