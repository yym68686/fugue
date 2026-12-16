package store

import (
	"context"
	"database/sql"
	"fmt"
	"fugue/internal/model"
	"sort"
	"strings"
	"time"
)

// AutomationPolicyFilter describes the authorization boundary for a policy
// read. PlatformAdmin is deliberately part of the store contract so a future
// API handler cannot accidentally omit tenant isolation when switching
// between the JSON and Postgres backends.
type AutomationPolicyFilter struct {
	TenantID      string
	ProjectID     string
	PlatformAdmin bool
}

// CreateAutomationPolicy persists a user-owned policy. Managed system
// policies are compiled from the registry and must never be written here.
func (s *Store) CreateAutomationPolicy(policy model.AutomationPolicy) (model.AutomationPolicy, error) {
	policy, err := normalizeAutomationPolicyForStore(policy)
	if err != nil {
		return model.AutomationPolicy{}, err
	}
	return withTxValue(s, 10*time.Second, func(ctx context.Context, tx *sql.Tx) (model.AutomationPolicy, error) {

		if err := pgLockAutomationPolicyParents(ctx, tx, policy); err != nil {
			return model.AutomationPolicy{}, err
		}
		now := time.Now().UTC()
		if policy.ID == "" {
			policy.ID = model.NewID("automation_policy")
		}
		policy.Generation = 1
		policy.CreatedAt = now
		policy.UpdatedAt = now
		rulesJSON, metadataJSON, err := marshalAutomationPolicyJSON(policy)
		if err != nil {
			return model.AutomationPolicy{}, err
		}

		stored, err := scanAutomationPolicy(tx.QueryRowContext(ctx, `
INSERT INTO fugue_automation_policies (
	id, tenant_id, project_id, name, description, kind, owner_type,
	scope_type, scope_id, mode, priority, managed, source_ref,
	rules_json, generation, metadata_json, created_at, updated_at
)
VALUES (
	$1, $2, $3, $4, $5, $6, $7,
	$8, $9, $10, $11, $12, $13,
	$14::jsonb, $15, $16::jsonb, $17, $18
)
RETURNING `+automationPolicySelectColumns,
			policy.ID, policy.TenantID, nullIfEmpty(policy.ProjectID), policy.Name, policy.Description, policy.Kind, policy.OwnerType,
			policy.Scope.Type, policy.Scope.ID, policy.Mode, policy.Priority, policy.Managed, policy.SourceRef,
			rulesJSON, policy.Generation, metadataJSON, policy.CreatedAt, policy.UpdatedAt,
		))
		if err != nil {
			return model.AutomationPolicy{}, mapDBErr(err)
		}
		return stored, nil
	})
}

// ListAutomationPolicies returns only user-owned persisted policies. Managed
// policies are projected by internal/automation and are intentionally absent.
func (s *Store) ListAutomationPolicies(filter AutomationPolicyFilter) ([]model.AutomationPolicy, error) {
	filter = normalizeAutomationPolicyFilter(filter)
	if !filter.PlatformAdmin && filter.TenantID == "" {
		return nil, fmt.Errorf("%w: tenant ID is required", ErrInvalidInput)
	}
	return s.pgListAutomationPoliciesContext(context.Background(), filter)
}

// ListAutomationShadowPolicies supplies the embedded evaluator's existing
// inventory, without giving the evaluator a platform-admin query interface.
// Keep disabled policies in the inventory for the existing scanned count.
func (s *Store) ListAutomationShadowPolicies(ctx context.Context) ([]model.AutomationPolicy, error) {
	return s.pgListAutomationPoliciesContext(ctx, AutomationPolicyFilter{PlatformAdmin: true})
}

func (s *Store) GetAutomationPolicy(id, tenantID string, platformAdmin bool) (model.AutomationPolicy, error) {
	id = strings.TrimSpace(id)
	tenantID = strings.TrimSpace(tenantID)
	if id == "" || (!platformAdmin && tenantID == "") {
		return model.AutomationPolicy{}, ErrInvalidInput
	}
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.AutomationPolicy, error) {

		query := `SELECT ` + automationPolicySelectColumns + `
FROM fugue_automation_policies
WHERE id = $1`
		args := []any{id}
		if !platformAdmin {
			args = append(args, tenantID)
			query += ` AND tenant_id = $2`
		}
		policy, err := scanAutomationPolicy(s.db.QueryRowContext(ctx, query, args...))
		if err != nil {
			return model.AutomationPolicy{}, mapDBErr(err)
		}
		return policy, nil
	})
}

// UpdateAutomationPolicy performs a compare-and-swap update. The parent
// tenant/project and ownership fields are immutable in this operation.
func (s *Store) UpdateAutomationPolicy(policy model.AutomationPolicy, tenantID string, platformAdmin bool, expectedGeneration int64) (model.AutomationPolicy, error) {
	id := strings.TrimSpace(policy.ID)
	tenantID = strings.TrimSpace(tenantID)
	if id == "" || expectedGeneration <= 0 || (!platformAdmin && tenantID == "") {
		return model.AutomationPolicy{}, ErrInvalidInput
	}
	policy.ID = id
	return withTxValue(s, 10*time.Second, func(ctx context.Context, tx *sql.Tx) (model.AutomationPolicy, error) {

		policy, err := normalizeAutomationPolicyForStore(policy)
		if err != nil {
			return model.AutomationPolicy{}, err
		}
		if err := pgLockAutomationPolicyParents(ctx, tx, policy); err != nil {
			return model.AutomationPolicy{}, err
		}
		existing, err := pgGetAutomationPolicyForUpdate(ctx, tx, policy.ID, tenantID, platformAdmin)
		if err != nil {
			return model.AutomationPolicy{}, err
		}
		if existing.Generation != expectedGeneration {
			return model.AutomationPolicy{}, ErrConflict
		}
		if strings.TrimSpace(policy.TenantID) != existing.TenantID ||
			strings.TrimSpace(policy.ProjectID) != existing.ProjectID ||
			strings.TrimSpace(policy.OwnerType) != existing.OwnerType ||
			policy.Managed != existing.Managed ||
			policy.Kind != existing.Kind {
			return model.AutomationPolicy{}, fmt.Errorf("%w: policy identity and ownership fields are immutable", ErrInvalidInput)
		}
		policy.ID = existing.ID
		policy.TenantID = existing.TenantID
		policy.ProjectID = existing.ProjectID
		policy.OwnerType = existing.OwnerType
		policy.Managed = existing.Managed
		policy.CreatedAt = existing.CreatedAt
		policy.Generation = existing.Generation + 1
		policy.UpdatedAt = time.Now().UTC()
		rulesJSON, metadataJSON, err := marshalAutomationPolicyJSON(policy)
		if err != nil {
			return model.AutomationPolicy{}, err
		}

		stored, err := scanAutomationPolicy(tx.QueryRowContext(ctx, `
UPDATE fugue_automation_policies
SET name = $2,
	description = $3,
	kind = $4,
	scope_type = $5,
	scope_id = $6,
	mode = $7,
	priority = $8,
	source_ref = $9,
	rules_json = $10::jsonb,
	generation = $11,
	metadata_json = $12::jsonb,
	updated_at = $13
WHERE id = $1 AND generation = $14
RETURNING `+automationPolicySelectColumns,
			policy.ID, policy.Name, policy.Description, policy.Kind,
			policy.Scope.Type, policy.Scope.ID, policy.Mode, policy.Priority,
			policy.SourceRef, rulesJSON, policy.Generation, metadataJSON,
			policy.UpdatedAt, expectedGeneration,
		))
		if err != nil {
			if err == sql.ErrNoRows {
				return model.AutomationPolicy{}, ErrConflict
			}
			return model.AutomationPolicy{}, mapDBErr(err)
		}
		return stored, nil
	})
}

func (s *Store) DeleteAutomationPolicy(id, tenantID string, platformAdmin bool, expectedGeneration int64) (model.AutomationPolicy, error) {
	id = strings.TrimSpace(id)
	tenantID = strings.TrimSpace(tenantID)
	if id == "" || expectedGeneration <= 0 || (!platformAdmin && tenantID == "") {
		return model.AutomationPolicy{}, ErrInvalidInput
	}
	return withTxValue(s, 10*time.Second, func(ctx context.Context, tx *sql.Tx) (model.AutomationPolicy, error) {

		existing, err := pgGetAutomationPolicyForUpdate(ctx, tx, id, tenantID, platformAdmin)
		if err != nil {
			return model.AutomationPolicy{}, err
		}
		if existing.Generation != expectedGeneration {
			return model.AutomationPolicy{}, ErrConflict
		}
		result, err := tx.ExecContext(ctx, `
DELETE FROM fugue_automation_policies
WHERE id = $1 AND generation = $2
`, id, expectedGeneration)
		if err != nil {
			return model.AutomationPolicy{}, fmt.Errorf("delete automation policy: %w", err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return model.AutomationPolicy{}, fmt.Errorf("read deleted automation policy row count: %w", err)
		}
		if affected != 1 {
			return model.AutomationPolicy{}, ErrConflict
		}
		return existing, nil
	})
}

func normalizeAutomationPolicyFilter(filter AutomationPolicyFilter) AutomationPolicyFilter {
	filter.TenantID = strings.TrimSpace(filter.TenantID)
	filter.ProjectID = strings.TrimSpace(filter.ProjectID)
	return filter
}

func normalizeAutomationPolicyForStore(policy model.AutomationPolicy) (model.AutomationPolicy, error) {
	policy.ID = strings.TrimSpace(policy.ID)
	policy.TenantID = strings.TrimSpace(policy.TenantID)
	policy.ProjectID = strings.TrimSpace(policy.ProjectID)
	policy.Name = strings.TrimSpace(policy.Name)
	policy.Description = strings.TrimSpace(policy.Description)
	policy.Kind = strings.TrimSpace(strings.ToLower(policy.Kind))
	policy.OwnerType = strings.TrimSpace(strings.ToLower(policy.OwnerType))
	policy.Scope.Type = strings.TrimSpace(strings.ToLower(policy.Scope.Type))
	policy.Scope.ID = strings.TrimSpace(policy.Scope.ID)
	policy.Mode = strings.TrimSpace(strings.ToLower(policy.Mode))
	policy.SourceRef = strings.TrimSpace(policy.SourceRef)

	if policy.TenantID == "" || policy.Name == "" || policy.Kind == "" ||
		policy.OwnerType == "" || policy.Scope.Type == "" {
		return model.AutomationPolicy{}, fmt.Errorf("%w: tenant, name, kind, owner type, and scope type are required", ErrInvalidInput)
	}
	if policy.OwnerType != model.AutomationOwnerUser || policy.Managed ||
		policy.Kind == model.AutomationPolicyKindManagedSystem {
		return model.AutomationPolicy{}, fmt.Errorf("%w: only unmanaged user policies may be persisted", ErrInvalidInput)
	}
	switch policy.Mode {
	case model.GatePolicyModeDisabled, model.GatePolicyModeShadow:
	default:
		return model.AutomationPolicy{}, fmt.Errorf("%w: user automation mode must be disabled or shadow", ErrInvalidInput)
	}
	if policy.Priority < 0 || int64(policy.Priority) > 2_147_483_647 {
		return model.AutomationPolicy{}, fmt.Errorf("%w: priority must fit a non-negative Postgres integer", ErrInvalidInput)
	}
	if policy.Scope.ID == "" && policy.Scope.Type != model.GatePolicyScopeCluster {
		return model.AutomationPolicy{}, fmt.Errorf("%w: non-cluster automation scopes require an ID", ErrInvalidInput)
	}
	if len(policy.Rules) == 0 {
		return model.AutomationPolicy{}, fmt.Errorf("%w: at least one automation rule is required", ErrInvalidInput)
	}

	rules := make([]model.AutomationRule, 0, len(policy.Rules))
	seenRuleIDs := make(map[string]struct{}, len(policy.Rules))
	for _, rule := range policy.Rules {
		rule.ID = strings.TrimSpace(rule.ID)
		rule.Description = strings.TrimSpace(rule.Description)
		rule.Trigger.Type = strings.TrimSpace(strings.ToLower(rule.Trigger.Type))
		rule.Trigger.Source = strings.TrimSpace(rule.Trigger.Source)
		rule.Trigger.InvariantID = strings.TrimSpace(rule.Trigger.InvariantID)
		if rule.Trigger.RequestMetric != nil {
			selector := *rule.Trigger.RequestMetric
			selector.Metric = strings.TrimSpace(strings.ToLower(selector.Metric))
			selector.Window = strings.TrimSpace(selector.Window)
			selector.StatusCodes = normalizeAutomationStatusCodes(selector.StatusCodes)
			selector.ErrorClasses = normalizeAutomationStrings(selector.ErrorClasses)
			rule.Trigger.RequestMetric = &selector
		}
		rule.Trigger.RequiredEvidence = normalizeAutomationStrings(rule.Trigger.RequiredEvidence)
		rule.Action.Type = strings.TrimSpace(rule.Action.Type)
		rule.Safety.ActionContractID = strings.TrimSpace(rule.Safety.ActionContractID)
		rule.Safety.GatePolicyID = strings.TrimSpace(rule.Safety.GatePolicyID)
		rule.Safety.TTL = strings.TrimSpace(rule.Safety.TTL)
		rule.Safety.RecoveryCondition = strings.TrimSpace(rule.Safety.RecoveryCondition)
		rule.Safety.RollbackAction = strings.TrimSpace(rule.Safety.RollbackAction)
		if rule.ID == "" || rule.Trigger.Type == "" || rule.Trigger.Source == "" ||
			rule.Action.Type == "" || rule.Safety.ActionContractID == "" ||
			rule.Safety.GatePolicyID == "" || rule.Safety.TTL == "" ||
			rule.Safety.RecoveryCondition == "" || rule.Safety.RollbackAction == "" {
			return model.AutomationPolicy{}, fmt.Errorf("%w: rule ID, trigger, action, and safety contract fields are required", ErrInvalidInput)
		}
		if !validPersistedAutomationTriggerType(rule.Trigger.Type) {
			return model.AutomationPolicy{}, fmt.Errorf("%w: unsupported automation trigger type %q", ErrInvalidInput, rule.Trigger.Type)
		}
		if rule.Trigger.Type == model.AutomationTriggerInvariant && rule.Trigger.InvariantID == "" {
			return model.AutomationPolicy{}, fmt.Errorf("%w: invariant triggers require an invariant ID", ErrInvalidInput)
		}
		if rule.Trigger.Type == model.AutomationTriggerRequestMetric {
			if err := validateAutomationRequestMetricSelector(rule.Trigger.RequestMetric); err != nil {
				return model.AutomationPolicy{}, err
			}
		} else if rule.Trigger.RequestMetric != nil {
			return model.AutomationPolicy{}, fmt.Errorf("%w: request_metric selector is only valid for request-metric triggers", ErrInvalidInput)
		}
		if _, exists := seenRuleIDs[rule.ID]; exists {
			return model.AutomationPolicy{}, fmt.Errorf("%w: duplicate rule ID %q", ErrInvalidInput, rule.ID)
		}
		seenRuleIDs[rule.ID] = struct{}{}
		if rule.Trigger.MinimumSamples < 0 || rule.Trigger.MinimumFailureDomains < 0 {
			return model.AutomationPolicy{}, fmt.Errorf("%w: trigger sample and failure-domain limits must not be negative", ErrInvalidInput)
		}
		if rule.Safety.BlastRadius.MaxApps < 0 ||
			rule.Safety.BlastRadius.MaxNodes < 0 ||
			rule.Safety.BlastRadius.MaxEdgesPerGroup < 0 ||
			rule.Safety.BlastRadius.PreserveMinHealthyEdgeGroups < 0 ||
			rule.Safety.BlastRadius.PreserveMinEligibleEdgesPerHost < 0 {
			return model.AutomationPolicy{}, fmt.Errorf("%w: blast-radius limits must not be negative", ErrInvalidInput)
		}
		var err error
		rule.Action.Parameters, err = normalizeAutomationMap(rule.Action.Parameters)
		if err != nil {
			return model.AutomationPolicy{}, err
		}
		rules = append(rules, rule)
	}
	policy.Rules = rules
	var err error
	policy.Metadata, err = normalizeAutomationMap(policy.Metadata)
	if err != nil {
		return model.AutomationPolicy{}, err
	}
	return policy, nil
}

func normalizePersistedAutomationPolicy(policy model.AutomationPolicy) (model.AutomationPolicy, error) {
	normalized, err := normalizeAutomationPolicyForStore(policy)
	if err != nil {
		return model.AutomationPolicy{}, fmt.Errorf("invalid persisted automation policy %q: %w", policy.ID, err)
	}
	if normalized.ID == "" || normalized.Generation <= 0 ||
		normalized.CreatedAt.IsZero() || normalized.UpdatedAt.IsZero() {
		return model.AutomationPolicy{}, fmt.Errorf(
			"%w: persisted automation policy %q has an invalid ID, generation, or timestamp",
			ErrInvalidInput,
			policy.ID,
		)
	}
	normalized.CreatedAt = normalized.CreatedAt.UTC()
	normalized.UpdatedAt = normalized.UpdatedAt.UTC()
	return normalized, nil
}

func findAutomationPolicyByID(policies []model.AutomationPolicy, id string) int {
	for index, policy := range policies {
		if policy.ID == id {
			return index
		}
	}
	return -1
}

func normalizeAutomationStrings(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	out := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, exists := seen[value]; exists {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func normalizeAutomationStatusCodes(values []int) []int {
	if len(values) == 0 {
		return nil
	}
	out := append([]int(nil), values...)
	sort.Ints(out)
	writeIndex := 0
	for _, value := range out {
		if writeIndex > 0 && out[writeIndex-1] == value {
			continue
		}
		out[writeIndex] = value
		writeIndex++
	}
	return out[:writeIndex]
}

func validateAutomationRequestMetricSelector(selector *model.AutomationRequestMetricSelector) error {
	if selector == nil {
		return fmt.Errorf("%w: request-metric triggers require a request_metric selector", ErrInvalidInput)
	}
	if selector.Metric == "" || selector.Window == "" {
		return fmt.Errorf("%w: request metric and window are required", ErrInvalidInput)
	}
	window, err := time.ParseDuration(selector.Window)
	if err != nil || window <= 0 || window > 24*time.Hour {
		return fmt.Errorf("%w: request metric window must be a positive duration no greater than 24h", ErrInvalidInput)
	}
	if len(selector.StatusCodes) == 0 && len(selector.ErrorClasses) == 0 {
		return fmt.Errorf("%w: request metric selector requires status codes or error classes", ErrInvalidInput)
	}
	for _, statusCode := range selector.StatusCodes {
		if statusCode < 100 || statusCode > 599 {
			return fmt.Errorf("%w: request metric status codes must be between 100 and 599", ErrInvalidInput)
		}
	}
	return nil
}

func normalizeAutomationMap(values map[string]string) (map[string]string, error) {
	if len(values) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(values))
	for key, value := range values {
		key = strings.TrimSpace(key)
		if key == "" {
			return nil, fmt.Errorf("%w: automation map keys must not be empty", ErrInvalidInput)
		}
		if _, exists := out[key]; exists {
			return nil, fmt.Errorf("%w: duplicate automation map key %q after normalization", ErrInvalidInput, key)
		}
		out[key] = strings.TrimSpace(value)
	}
	return out, nil
}

func validPersistedAutomationTriggerType(triggerType string) bool {
	switch triggerType {
	case model.AutomationTriggerInvariant,
		model.AutomationTriggerRequestMetric,
		model.AutomationTriggerSyntheticProbe,
		model.AutomationTriggerEvent,
		model.AutomationTriggerSchedule:
		return true
	default:
		return false
	}
}

func cloneAutomationPolicy(policy model.AutomationPolicy) model.AutomationPolicy {
	policy.Rules = append([]model.AutomationRule(nil), policy.Rules...)
	for index := range policy.Rules {
		policy.Rules[index].Trigger.RequiredEvidence = append([]string(nil), policy.Rules[index].Trigger.RequiredEvidence...)
		if selector := policy.Rules[index].Trigger.RequestMetric; selector != nil {
			cloned := *selector
			cloned.StatusCodes = append([]int(nil), selector.StatusCodes...)
			cloned.ErrorClasses = append([]string(nil), selector.ErrorClasses...)
			policy.Rules[index].Trigger.RequestMetric = &cloned
		}
		policy.Rules[index].Action.Parameters = cloneAutomationMap(policy.Rules[index].Action.Parameters)
	}
	policy.Metadata = cloneAutomationMap(policy.Metadata)
	return policy
}

func cloneAutomationMap(values map[string]string) map[string]string {
	if len(values) == 0 {
		return nil
	}
	out := make(map[string]string, len(values))
	for key, value := range values {
		out[key] = value
	}
	return out
}

const automationPolicySelectColumns = `
id, tenant_id, project_id, name, description, kind, owner_type,
scope_type, scope_id, mode, priority, managed, source_ref,
rules_json, generation, metadata_json, created_at, updated_at`

func (s *Store) pgListAutomationPoliciesContext(ctx context.Context, filter AutomationPolicyFilter) ([]model.AutomationPolicy, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	args := make([]any, 0, 2)
	clauses := []string{"owner_type = 'user'", "managed = FALSE"}
	if filter.TenantID != "" {
		args = append(args, filter.TenantID)
		clauses = append(clauses, fmt.Sprintf("tenant_id = $%d", len(args)))
	}
	if filter.ProjectID != "" {
		args = append(args, filter.ProjectID)
		clauses = append(clauses, fmt.Sprintf("project_id = $%d", len(args)))
	}
	query := `SELECT ` + automationPolicySelectColumns + `
FROM fugue_automation_policies
WHERE ` + strings.Join(clauses, " AND ") + `
ORDER BY tenant_id ASC, project_id ASC NULLS FIRST, priority DESC, lower(name) ASC, id ASC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list automation policies: %w", err)
	}
	defer rows.Close()

	policies := make([]model.AutomationPolicy, 0)
	for rows.Next() {
		policy, err := scanAutomationPolicy(rows)
		if err != nil {
			return nil, fmt.Errorf("scan automation policy: %w", err)
		}
		policies = append(policies, policy)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate automation policies: %w", err)
	}
	return policies, nil
}

func (s *Store) pgDeleteAutomationPoliciesByAppTx(ctx context.Context, tx *sql.Tx, appID string) error {
	if _, err := tx.ExecContext(ctx, `
DELETE FROM fugue_automation_policies
WHERE scope_type = $1 AND scope_id = $2
`, model.AutomationScopeApp, appID); err != nil {
		return fmt.Errorf("delete automation policies for app %s: %w", appID, err)
	}
	return nil
}

func pgGetAutomationPolicyForUpdate(ctx context.Context, tx *sql.Tx, id, tenantID string, platformAdmin bool) (model.AutomationPolicy, error) {
	query := `SELECT ` + automationPolicySelectColumns + `
FROM fugue_automation_policies
WHERE id = $1`
	args := []any{id}
	if !platformAdmin {
		args = append(args, tenantID)
		query += ` AND tenant_id = $2`
	}
	query += ` FOR UPDATE`
	policy, err := scanAutomationPolicy(tx.QueryRowContext(ctx, query, args...))
	if err != nil {
		return model.AutomationPolicy{}, mapDBErr(err)
	}
	return policy, nil
}

func pgLockAutomationPolicyParents(ctx context.Context, tx *sql.Tx, policy model.AutomationPolicy) error {
	var tenantID string
	if err := tx.QueryRowContext(ctx, `
SELECT id
FROM fugue_tenants
WHERE id = $1
FOR KEY SHARE
`, policy.TenantID).Scan(&tenantID); err != nil {
		return mapDBErr(err)
	}
	if policy.ProjectID == "" {
		if policy.Scope.Type == model.AutomationScopeApp {
			return fmt.Errorf("%w: app-scoped automation policies require a project", ErrInvalidInput)
		}
		return nil
	}
	var (
		projectTenantID   string
		deleteRequestedAt sql.NullTime
	)
	if err := tx.QueryRowContext(ctx, `
SELECT tenant_id, delete_requested_at
FROM fugue_projects
WHERE id = $1
FOR KEY SHARE
`, policy.ProjectID).Scan(&projectTenantID, &deleteRequestedAt); err != nil {
		return mapDBErr(err)
	}
	if projectTenantID != policy.TenantID {
		return ErrNotFound
	}
	if deleteRequestedAt.Valid {
		return ErrConflict
	}
	if err := rejectProjectTransferTx(ctx, tx, policy.ProjectID); err != nil {
		return err
	}
	if policy.Scope.Type != model.AutomationScopeApp {
		return nil
	}
	var (
		appTenantID  string
		appProjectID string
		appPhase     string
	)
	if err := tx.QueryRowContext(ctx, `
SELECT tenant_id, project_id, lower(COALESCE(status_json->>'phase', ''))
FROM fugue_apps
WHERE id = $1
FOR KEY SHARE
`, policy.Scope.ID).Scan(&appTenantID, &appProjectID, &appPhase); err != nil {
		return mapDBErr(err)
	}
	if appTenantID != policy.TenantID ||
		appProjectID != policy.ProjectID ||
		appPhase == "deleted" ||
		appPhase == "deleting" {
		return ErrNotFound
	}
	return nil
}

func marshalAutomationPolicyJSON(policy model.AutomationPolicy) ([]byte, []byte, error) {
	rulesJSON, err := marshalJSON(policy.Rules)
	if err != nil {
		return nil, nil, err
	}
	metadata := policy.Metadata
	if metadata == nil {
		metadata = map[string]string{}
	}
	metadataJSON, err := marshalJSON(metadata)
	if err != nil {
		return nil, nil, err
	}
	return rulesJSON, metadataJSON, nil
}

func scanAutomationPolicy(scanner sqlScanner) (model.AutomationPolicy, error) {
	var (
		policy      model.AutomationPolicy
		projectID   sql.NullString
		rulesRaw    []byte
		metadataRaw []byte
	)
	if err := scanner.Scan(
		&policy.ID,
		&policy.TenantID,
		&projectID,
		&policy.Name,
		&policy.Description,
		&policy.Kind,
		&policy.OwnerType,
		&policy.Scope.Type,
		&policy.Scope.ID,
		&policy.Mode,
		&policy.Priority,
		&policy.Managed,
		&policy.SourceRef,
		&rulesRaw,
		&policy.Generation,
		&metadataRaw,
		&policy.CreatedAt,
		&policy.UpdatedAt,
	); err != nil {
		return model.AutomationPolicy{}, err
	}
	rules, err := decodeJSONValue[[]model.AutomationRule](rulesRaw)
	if err != nil {
		return model.AutomationPolicy{}, err
	}
	metadata, err := decodeJSONValue[map[string]string](metadataRaw)
	if err != nil {
		return model.AutomationPolicy{}, err
	}
	policy.ProjectID = projectID.String
	policy.Rules = rules
	policy.Metadata = metadata
	policy.CreatedAt = policy.CreatedAt.UTC()
	policy.UpdatedAt = policy.UpdatedAt.UTC()
	normalized, err := normalizePersistedAutomationPolicy(policy)
	if err != nil {
		return model.AutomationPolicy{}, err
	}
	return cloneAutomationPolicy(normalized), nil
}
