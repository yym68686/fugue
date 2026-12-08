package store

import (
	"context"
	"database/sql"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/sshidentity"
)

func (s *Store) ConfigureSSHIdentityKeyring(keyring sshidentity.Keyring) {
	s.sshIdentity.ConfigureKeyring(keyring)
}

func (s *Store) ConfigureSSHIdentityKeyFile(path string) {
	s.sshIdentity.ConfigureKeyFile(path)
}

func (s *Store) PrepareAppSSHIdentity(tenantID, appID string) (model.AppSSHIdentity, error) {
	if strings.TrimSpace(tenantID) == "" || strings.TrimSpace(appID) == "" {
		return model.AppSSHIdentity{}, ErrInvalidInput
	}
	return withTxValue(s, 15*time.Second, func(ctx context.Context, tx *sql.Tx) (model.AppSSHIdentity, error) {
		app, err := s.pgGetAppTx(ctx, tx, appID, true)
		if err != nil {
			return model.AppSSHIdentity{}, mapDBErr(err)
		}
		if app.TenantID != tenantID || isDeletedApp(app) {
			return model.AppSSHIdentity{}, ErrNotFound
		}
		identity, err := s.sshIdentity.Prepare(ctx, tx, tenantID, appID, mapDBErr)
		if err != nil {
			return model.AppSSHIdentity{}, err
		}
		return identity, nil
	})
}

func (s *Store) GetAppSSHIdentity(tenantID, appID string) (model.AppSSHIdentity, error) {
	if err := s.authorizeAppSSHIdentity(tenantID, appID); err != nil {
		return model.AppSSHIdentity{}, err
	}
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.AppSSHIdentity, error) {
		return s.sshIdentity.Identity(ctx, s.db, tenantID, appID, mapDBErr)
	})
}

func (s *Store) AppSSHIdentityPrivateKey(tenantID, appID, identityID string) ([]byte, error) {
	if strings.TrimSpace(identityID) == "" {
		return nil, ErrInvalidInput
	}
	if err := s.authorizeAppSSHIdentity(tenantID, appID); err != nil {
		return nil, err
	}
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) ([]byte, error) {
		return s.sshIdentity.PrivateKey(ctx, s.db, tenantID, appID, identityID, mapDBErr)
	})
}

func (s *Store) authorizeAppSSHIdentity(tenantID, appID string) error {
	if strings.TrimSpace(tenantID) == "" || strings.TrimSpace(appID) == "" {
		return ErrInvalidInput
	}
	app, err := s.GetApp(appID)
	if err != nil {
		return err
	}
	if app.TenantID != tenantID || isDeletedApp(app) {
		return ErrNotFound
	}
	return nil
}
