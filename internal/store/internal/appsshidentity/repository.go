package appsshidentity

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"time"

	"fugue/internal/model"
	"fugue/internal/sshidentity"
	storecontract "fugue/internal/store/contract"
)

// Repository owns the application identity and the keyring needed to open or
// create it. App lifecycle access is supplied by the transaction coordinator.
type Repository struct {
	mu      sync.RWMutex
	keys    sshidentity.Keyring
	keyFile string
}

func (r *Repository) ConfigureKeyring(keyring sshidentity.Keyring) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.keys = keyring
	r.keyFile = ""
}

func (r *Repository) ConfigureKeyFile(path string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.keyFile = strings.TrimSpace(path)
}

func (r *Repository) keyring() (sshidentity.Keyring, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.keyFile != "" {
		return sshidentity.LoadKeyring(r.keyFile)
	}
	if !r.keys.Configured() {
		return sshidentity.Keyring{}, sshidentity.ErrKeyUnavailable
	}
	return r.keys, nil
}

func (r *Repository) Identity(ctx context.Context, db *sql.DB, tenantID, appID string, mapDBErr func(error) error) (model.AppSSHIdentity, error) {
	record, err := load(ctx, db, tenantID, appID, mapDBErr)
	return record.Identity, err
}

func (r *Repository) PrivateKey(ctx context.Context, db *sql.DB, tenantID, appID, identityID string, mapDBErr func(error) error) ([]byte, error) {
	record, err := load(ctx, db, tenantID, appID, mapDBErr)
	if err != nil {
		return nil, err
	}
	if record.Identity.ID != identityID {
		return nil, storecontract.ErrConflict
	}
	keys, err := r.keyring()
	if err != nil {
		return nil, err
	}
	return keys.PrivateKeyPEM(record)
}

func load(ctx context.Context, db *sql.DB, tenantID, appID string, mapDBErr func(error) error) (model.AppSSHIdentityRecord, error) {
	var raw, publicRaw []byte
	err := db.QueryRowContext(ctx, `SELECT anchor.public_body, identity.body
FROM fugue_app_ssh_identity_anchors anchor LEFT JOIN fugue_app_ssh_identities identity ON identity.app_id=anchor.app_id
WHERE anchor.app_id = $1 AND anchor.tenant_id = $2`, appID, tenantID).Scan(&publicRaw, &raw)
	if err != nil {
		return model.AppSSHIdentityRecord{}, mapDBErr(err)
	}
	return decodeAnchoredSSHIdentity(raw, publicRaw, tenantID, appID)
}

// Prepare uses the caller's application row lock and stages both records for
// the coordinator to commit together.
func (r *Repository) Prepare(ctx context.Context, transaction *sql.Tx, tenantID, appID string, mapDBErr func(error) error) (model.AppSSHIdentity, error) {
	keyring, err := r.keyring()
	if err != nil {
		return model.AppSSHIdentity{}, err
	}
	var raw, publicRaw []byte
	err = transaction.QueryRowContext(ctx, `SELECT anchor.public_body, identity.body
FROM fugue_app_ssh_identity_anchors anchor LEFT JOIN fugue_app_ssh_identities identity ON identity.app_id=anchor.app_id
WHERE anchor.app_id = $1`, appID).Scan(&publicRaw, &raw)
	if err == nil {
		record, err := decodeAnchoredSSHIdentity(raw, publicRaw, tenantID, appID)
		if err != nil {
			return model.AppSSHIdentity{}, err
		}
		if _, err := keyring.Signer(record); err != nil {
			return model.AppSSHIdentity{}, err
		}
		return record.Identity, nil
	}
	if !errors.Is(mapDBErr(err), storecontract.ErrNotFound) {
		return model.AppSSHIdentity{}, err
	}
	record, err := keyring.Create(tenantID, appID, time.Now().UTC())
	if err != nil {
		return model.AppSSHIdentity{}, err
	}
	raw, err = json.Marshal(record)
	if err != nil {
		return model.AppSSHIdentity{}, err
	}
	publicRaw, err = json.Marshal(record.Identity)
	if err != nil {
		return model.AppSSHIdentity{}, err
	}
	if _, err = transaction.ExecContext(ctx, `INSERT INTO fugue_app_ssh_identity_anchors (app_id, tenant_id, identity_id, public_body)
VALUES ($1, $2, $3, $4::jsonb)`, appID, tenantID, record.Identity.ID, string(publicRaw)); err != nil {
		return model.AppSSHIdentity{}, fmt.Errorf("reserve SSH identity: %w", mapDBErr(err))
	}
	if _, err = transaction.ExecContext(ctx, `INSERT INTO fugue_app_ssh_identities (app_id, tenant_id, identity_id, body)
VALUES ($1, $2, $3, $4::jsonb)`, appID, tenantID, record.Identity.ID, string(raw)); err != nil {
		return model.AppSSHIdentity{}, fmt.Errorf("persist SSH identity: %w", mapDBErr(err))
	}
	return record.Identity, nil
}

func validateStoredSSHIdentity(record model.AppSSHIdentityRecord, tenantID, appID string) error {
	if record.Identity.TenantID != tenantID || record.Identity.AppID != appID || record.Ciphertext == "" || record.EncryptionKeyID == "" {
		return sshidentity.ErrIntegrity
	}
	if err := sshidentity.ValidatePublic(record.Identity); err != nil {
		return sshidentity.ErrIntegrity
	}
	return nil
}

func decodeStoredSSHIdentity(raw []byte, tenantID, appID string) (model.AppSSHIdentityRecord, error) {
	var record model.AppSSHIdentityRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return model.AppSSHIdentityRecord{}, sshidentity.ErrIntegrity
	}
	if err := validateStoredSSHIdentity(record, tenantID, appID); err != nil {
		return model.AppSSHIdentityRecord{}, err
	}
	return record, nil
}

func decodeAnchoredSSHIdentity(raw, publicRaw []byte, tenantID, appID string) (model.AppSSHIdentityRecord, error) {
	record, err := decodeStoredSSHIdentity(raw, tenantID, appID)
	if err != nil {
		return model.AppSSHIdentityRecord{}, err
	}
	var anchor model.AppSSHIdentity
	if json.Unmarshal(publicRaw, &anchor) != nil || !reflect.DeepEqual(anchor, record.Identity) {
		return model.AppSSHIdentityRecord{}, sshidentity.ErrIntegrity
	}
	return record, nil
}
