package store

import (
	"fugue/internal/model"
	"fugue/internal/store/contract"
	"fugue/internal/store/internal/apikeypg"
)

func (s *Store) apiKeys() apikeypg.Repository {
	return apikeypg.New(s.db, s.pgTenantExistsTx, mapDBErr)
}

type apiKeyAdministration struct{ contract.APIKeyAdministration }

func (s *Store) APIKeyAdministration() contract.APIKeyAdministration {
	return apiKeyAdministration{APIKeyAdministration: s.apiKeys()}
}

func (s *Store) IsActivePlatformAdminAPIKey(id string) bool {
	return s.apiKeys().IsActivePlatformAdmin(id)
}

func (s *Store) ListAPIKeys(tenantID string, platformAdmin bool) ([]model.APIKey, error) {
	return s.apiKeys().ListAPIKeys(tenantID, platformAdmin)
}

func (s *Store) GetAPIKey(id string) (model.APIKey, error) {
	return s.apiKeys().GetAPIKey(id)
}

func (s *Store) CreateAPIKey(tenantID, label string, scopes []string) (model.APIKey, string, error) {
	return s.apiKeys().CreateAPIKey(tenantID, label, scopes)
}

func (s *Store) UpdateAPIKey(id string, label *string, scopes *[]string) (model.APIKey, error) {
	return s.apiKeys().UpdateAPIKey(id, label, scopes)
}

func (s *Store) RotateAPIKey(id string, label *string, scopes *[]string) (model.APIKey, string, error) {
	return s.apiKeys().RotateAPIKey(id, label, scopes)
}

func (s *Store) DisableAPIKey(id string) (model.APIKey, error) {
	return s.apiKeys().DisableAPIKey(id)
}

func (s *Store) EnableAPIKey(id string) (model.APIKey, error) {
	return s.apiKeys().EnableAPIKey(id)
}

func (s *Store) DeleteAPIKey(id string) (model.APIKey, error) {
	return s.apiKeys().DeleteAPIKey(id)
}

func (s *Store) AuthenticateAPIKey(secret string) (model.Principal, error) {
	return s.apiKeys().AuthenticateAPIKey(secret)
}
