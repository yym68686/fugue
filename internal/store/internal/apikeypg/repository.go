package apikeypg

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"fugue/internal/model"
	pkg "fugue/internal/packagerelease"
	"fugue/internal/store/contract"
)

type Repository struct {
	db           *sql.DB
	tenantExists func(context.Context, *sql.Tx, string) (bool, error)
	mapError     func(error) error
}

func New(db *sql.DB, tenantExists func(context.Context, *sql.Tx, string) (bool, error), mapError func(error) error) Repository {
	return Repository{db: db, tenantExists: tenantExists, mapError: mapError}
}

func (s Repository) ListAPIKeys(tenantID string, platformAdmin bool) ([]model.APIKey, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	query := `
SELECT id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
FROM fugue_api_keys
`
	args := make([]any, 0, 1)
	if !platformAdmin {
		query += ` WHERE tenant_id = $1`
		args = append(args, tenantID)
	}
	query += ` ORDER BY created_at ASC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list api keys: %w", err)
	}
	defer rows.Close()

	keys := make([]model.APIKey, 0)
	for rows.Next() {
		key, err := scanAPIKey(rows)
		if err != nil {
			return nil, err
		}
		keys = append(keys, redactAPIKey(key))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate api keys: %w", err)
	}
	return keys, nil
}

func (s Repository) GetAPIKey(id string) (model.APIKey, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	key, err := s.get(ctx, s.db, id)
	if err != nil {
		return model.APIKey{}, err
	}
	return redactAPIKey(key), nil
}

func (s Repository) CreateAPIKey(tenantID, label string, scopes []string) (model.APIKey, string, error) {
	label = strings.TrimSpace(label)
	if label == "" {
		return model.APIKey{}, "", contract.ErrInvalidInput
	}
	if len(scopes) == 0 {
		return model.APIKey{}, "", contract.ErrInvalidInput
	}

	secret := model.NewSecret("fugue_pk")
	key := model.APIKey{
		ID:        model.NewID("apikey"),
		TenantID:  tenantID,
		Label:     label,
		Prefix:    model.SecretPrefix(secret),
		Hash:      model.HashSecret(secret),
		Status:    model.APIKeyStatusActive,
		Scopes:    model.NormalizeScopes(scopes),
		CreatedAt: time.Now().UTC(),
	}
	scopesJSON, err := marshalJSON(key.Scopes)
	if err != nil {
		return model.APIKey{}, "", err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.APIKey{}, "", fmt.Errorf("begin create api key transaction: %w", err)
	}
	defer tx.Rollback()

	if tenantID != "" {
		exists, err := s.tenantExists(ctx, tx, tenantID)
		if err != nil {
			return model.APIKey{}, "", err
		}
		if !exists {
			return model.APIKey{}, "", contract.ErrNotFound
		}
	}

	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_api_keys (id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULL, NULL)
`, key.ID, nullIfEmpty(key.TenantID), key.Label, key.Prefix, key.Hash, key.Status, scopesJSON, key.CreatedAt); err != nil {
		return model.APIKey{}, "", s.mapError(err)
	}
	if err := tx.Commit(); err != nil {
		return model.APIKey{}, "", fmt.Errorf("commit create api key transaction: %w", err)
	}

	return redactAPIKey(key), secret, nil
}

func (s Repository) UpdateAPIKey(id string, label *string, scopes *[]string) (model.APIKey, error) {
	id = strings.TrimSpace(id)
	if id == "" || (label == nil && scopes == nil) {
		return model.APIKey{}, contract.ErrInvalidInput
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.APIKey{}, fmt.Errorf("begin update api key transaction: %w", err)
	}
	defer tx.Rollback()

	current, err := scanAPIKey(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
FROM fugue_api_keys
WHERE id = $1
FOR UPDATE
`, id))
	if err != nil {
		return model.APIKey{}, s.mapError(err)
	}
	updated, err := applyAPIKeyUpdates(current, label, scopes)
	if err != nil {
		return model.APIKey{}, err
	}
	scopesJSON, err := marshalJSON(updated.Scopes)
	if err != nil {
		return model.APIKey{}, err
	}

	key, err := scanAPIKey(tx.QueryRowContext(ctx, `
UPDATE fugue_api_keys
SET label = $2,
	scopes_json = $3
WHERE id = $1
RETURNING id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
`, id, updated.Label, scopesJSON))
	if err != nil {
		return model.APIKey{}, s.mapError(err)
	}
	if err := tx.Commit(); err != nil {
		return model.APIKey{}, fmt.Errorf("commit update api key transaction: %w", err)
	}
	return redactAPIKey(key), nil
}

func (s Repository) RotateAPIKey(id string, label *string, scopes *[]string) (model.APIKey, string, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return model.APIKey{}, "", contract.ErrInvalidInput
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.APIKey{}, "", fmt.Errorf("begin rotate api key transaction: %w", err)
	}
	defer tx.Rollback()

	current, err := scanAPIKey(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
FROM fugue_api_keys
WHERE id = $1
FOR UPDATE
`, id))
	if err != nil {
		return model.APIKey{}, "", s.mapError(err)
	}
	updated, err := applyAPIKeyUpdates(current, label, scopes)
	if err != nil {
		return model.APIKey{}, "", err
	}

	secret := model.NewSecret("fugue_pk")
	updated.Prefix = model.SecretPrefix(secret)
	updated.Hash = model.HashSecret(secret)

	scopesJSON, err := marshalJSON(updated.Scopes)
	if err != nil {
		return model.APIKey{}, "", err
	}
	key, err := scanAPIKey(tx.QueryRowContext(ctx, `
UPDATE fugue_api_keys
SET label = $2,
	prefix = $3,
	hash = $4,
	scopes_json = $5
WHERE id = $1
RETURNING id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
`, id, updated.Label, updated.Prefix, updated.Hash, scopesJSON))
	if err != nil {
		return model.APIKey{}, "", s.mapError(err)
	}
	if err := tx.Commit(); err != nil {
		return model.APIKey{}, "", fmt.Errorf("commit rotate api key transaction: %w", err)
	}
	return redactAPIKey(key), secret, nil
}

func (s Repository) DisableAPIKey(id string) (model.APIKey, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return model.APIKey{}, contract.ErrInvalidInput
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	now := time.Now().UTC()
	key, err := scanAPIKey(s.db.QueryRowContext(ctx, `
UPDATE fugue_api_keys
SET status = $2,
	disabled_at = COALESCE(disabled_at, $3)
WHERE id = $1
RETURNING id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
`, id, model.APIKeyStatusDisabled, now))
	if err != nil {
		return model.APIKey{}, s.mapError(err)
	}
	return redactAPIKey(key), nil
}

func (s Repository) EnableAPIKey(id string) (model.APIKey, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return model.APIKey{}, contract.ErrInvalidInput
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	key, err := scanAPIKey(s.db.QueryRowContext(ctx, `
UPDATE fugue_api_keys
SET status = $2,
	disabled_at = NULL
WHERE id = $1
RETURNING id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
`, id, model.APIKeyStatusActive))
	if err != nil {
		return model.APIKey{}, s.mapError(err)
	}
	return redactAPIKey(key), nil
}

func (s Repository) DeleteAPIKey(id string) (model.APIKey, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return model.APIKey{}, contract.ErrInvalidInput
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	key, err := scanAPIKey(s.db.QueryRowContext(ctx, `
DELETE FROM fugue_api_keys
WHERE id = $1
RETURNING id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
`, id))
	if err != nil {
		return model.APIKey{}, s.mapError(err)
	}
	return redactAPIKey(key), nil
}

func (s Repository) AuthenticateAPIKey(secret string) (model.Principal, error) {
	if strings.TrimSpace(secret) == "" {
		return model.Principal{}, contract.ErrInvalidInput
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	key, err := scanAPIKey(s.db.QueryRowContext(ctx, `
WITH matched AS MATERIALIZED (
	SELECT id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
	FROM fugue_api_keys
	WHERE hash = $1
	  AND status = $2
	LIMIT 1
),
touched AS (
	UPDATE fugue_api_keys
	SET last_used_at = NOW()
	WHERE id IN (SELECT id FROM matched)
	  AND (
		last_used_at IS NULL
		OR last_used_at < NOW() - ($3::bigint * INTERVAL '1 millisecond')
	  )
	RETURNING id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
)
SELECT id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
FROM touched
UNION ALL
SELECT id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
FROM matched
WHERE NOT EXISTS (SELECT 1 FROM touched)
`, model.HashSecret(secret), model.APIKeyStatusActive, int64(time.Minute/time.Millisecond)))
	if err != nil {
		return model.Principal{}, s.mapError(err)
	}

	scopes := make(map[string]struct{}, len(key.Scopes))
	for _, scope := range key.Scopes {
		scopes[scope] = struct{}{}
	}
	return model.Principal{
		ActorType: model.ActorTypeAPIKey,
		ActorID:   key.ID,
		TenantID:  key.TenantID,
		Scopes:    scopes,
	}, nil
}

type rowQuery interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (s Repository) get(ctx context.Context, db rowQuery, id string) (model.APIKey, error) {
	key, err := scanAPIKey(db.QueryRowContext(ctx, `
SELECT id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
FROM fugue_api_keys
WHERE id = $1
`, id))
	if err != nil {
		return model.APIKey{}, s.mapError(err)
	}
	return key, nil
}

// ActiveTenant verifies a grant subject using the caller's existing transaction.
func (s Repository) ActiveTenant(ctx context.Context, tx *sql.Tx, id string) (string, error) {
	key, err := s.get(ctx, tx, id)
	if err != nil {
		return "", err
	}
	if key.Status != model.APIKeyStatusActive {
		return "", contract.ErrNotFound
	}
	return key.TenantID, nil
}

// IsActivePlatformAdmin supplies Controller with a decision without returning credential material.
func (s Repository) IsActivePlatformAdmin(id string) bool {
	key, err := s.GetAPIKey(id)
	if err != nil || key.Status != model.APIKeyStatusActive || key.DisabledAt != nil {
		return false
	}
	return slices.Contains(key.Scopes, "platform.admin") || slices.Contains(key.Scopes, "*")
}

type sqlScanner interface{ Scan(...any) error }

func scanAPIKey(scanner sqlScanner) (model.APIKey, error) {
	var key model.APIKey
	var tenantID sql.NullString
	var status sql.NullString
	var scopesRaw []byte
	var lastUsedAt sql.NullTime
	var disabledAt sql.NullTime
	if err := scanner.Scan(&key.ID, &tenantID, &key.Label, &key.Prefix, &key.Hash, &status, &scopesRaw, &key.CreatedAt, &lastUsedAt, &disabledAt); err != nil {
		return model.APIKey{}, err
	}
	key.TenantID = tenantID.String
	key.Status = normalizeAPIKeyStatus(status.String)
	scopes, err := decodeScopes(scopesRaw)
	if err != nil {
		return model.APIKey{}, err
	}
	key.Scopes = scopes
	if lastUsedAt.Valid {
		key.LastUsedAt = &lastUsedAt.Time
	}
	if disabledAt.Valid {
		key.DisabledAt = &disabledAt.Time
	}
	normalizeAPIKeyForRead(&key)
	return key, nil
}

func normalizeAPIKeyStatus(status string) string {
	switch strings.TrimSpace(strings.ToLower(status)) {
	case "", model.APIKeyStatusActive:
		return model.APIKeyStatusActive
	case model.APIKeyStatusDisabled:
		return model.APIKeyStatusDisabled
	default:
		return model.APIKeyStatusActive
	}
}

func normalizeAPIKeyForRead(key *model.APIKey) {
	if key == nil {
		return
	}
	key.Status = normalizeAPIKeyStatus(key.Status)
	if key.Status != model.APIKeyStatusDisabled {
		key.DisabledAt = nil
	}
}

func redactAPIKey(key model.APIKey) model.APIKey {
	normalizeAPIKeyForRead(&key)
	key.Hash = ""
	return key
}

func applyAPIKeyUpdates(key model.APIKey, label *string, scopes *[]string) (model.APIKey, error) {
	updated := key
	if label != nil {
		trimmed := strings.TrimSpace(*label)
		if trimmed == "" {
			return model.APIKey{}, contract.ErrInvalidInput
		}
		updated.Label = trimmed
	}
	if scopes != nil {
		normalized := model.NormalizeScopes(*scopes)
		if len(normalized) == 0 {
			return model.APIKey{}, contract.ErrInvalidInput
		}
		updated.Scopes = normalized
	}
	return updated, nil
}

func nullIfEmpty(value string) any {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	return strings.TrimSpace(value)
}

func marshalJSON(scopes []string) ([]byte, error) {
	raw, err := json.Marshal(scopes)
	if err != nil {
		return nil, fmt.Errorf("marshal json: %w", err)
	}
	return raw, nil
}

func decodeScopes(raw []byte) ([]string, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, nil
	}
	var scopes []string
	if err := json.Unmarshal(raw, &scopes); err != nil {
		return nil, fmt.Errorf("unmarshal json value: %w", err)
	}
	return scopes, nil
}

type PackageWorkerContact struct {
	Target      string     `json:"target"`
	LastContact *time.Time `json:"last_contact,omitempty"`
}

// Reuse the throttled key contact timestamp. This describes an authenticated
// contact, not a guarantee of machine readiness or available resources.
func (s Repository) PackageWorkerContacts(ctx context.Context, p model.Project) ([]PackageWorkerContact, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT split_part(scopes_json->>0, ':', 3), MAX(last_used_at)
 FROM fugue_api_keys WHERE tenant_id=$1 AND status=$2 AND disabled_at IS NULL
 AND jsonb_array_length(scopes_json)=1 AND split_part(scopes_json->>0, ':', 1)='package.worker'
 AND split_part(scopes_json->>0, ':', 2)=$3 GROUP BY 1 ORDER BY 1`, p.TenantID, model.APIKeyStatusActive, p.ID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []PackageWorkerContact{}
	for rows.Next() {
		var worker PackageWorkerContact
		if err := rows.Scan(&worker.Target, &worker.LastContact); err != nil {
			return nil, err
		}
		if (pkg.Worker{Target: worker.Target}).ValidTarget() {
			out = append(out, worker)
		}
	}
	return out, rows.Err()
}
