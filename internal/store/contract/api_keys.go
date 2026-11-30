package contract

import "fugue/internal/model"

// APIKeyAdministration manages HTTP key administration without authenticating request credentials.
type APIKeyAdministration interface {
	ListAPIKeys(tenantID string, platformAdmin bool) ([]model.APIKey, error)
	GetAPIKey(id string) (model.APIKey, error)
	CreateAPIKey(tenantID, label string, scopes []string) (model.APIKey, string, error)
	UpdateAPIKey(id string, label *string, scopes *[]string) (model.APIKey, error)
	RotateAPIKey(id string, label *string, scopes *[]string) (model.APIKey, string, error)
	DisableAPIKey(id string) (model.APIKey, error)
	EnableAPIKey(id string) (model.APIKey, error)
	DeleteAPIKey(id string) (model.APIKey, error)
}
