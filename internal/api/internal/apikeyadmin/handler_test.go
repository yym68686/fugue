package apikeyadmin

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/store/contract"
	"fugue/internal/testkit"
)

type keyLookup struct {
	contract.APIKeyAdministration
	key model.APIKey
}

func (keys keyLookup) GetAPIKey(string) (model.APIKey, error) { return keys.key, nil }

func TestRotationRequiresTenantAndRetainedScopes(t *testing.T) {
	identity := model.Principal{TenantID: "caller", Scopes: map[string]struct{}{"apikey.write": {}}}
	for _, test := range []struct {
		name, tenant, body, response string
	}{
		{"foreign key", "another", "", "api key is not visible to this tenant"},
		{"empty body retains stronger scopes", "caller", "", "cannot mint scopes you do not hold"},
		{"explicit stronger scopes", "caller", `{"scopes":[" app.write "]}`, "cannot mint scopes you do not hold"},
	} {
		t.Run(test.name, func(t *testing.T) {
			handler := Handler{
				Keys: func() contract.APIKeyAdministration {
					return keyLookup{key: model.APIKey{TenantID: test.tenant, Scopes: []string{"app.write"}}}
				},
				Principal: func(*http.Request) model.Principal { return identity },
			}
			response := httptest.NewRecorder()
			handler.RotateAPIKey(response, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(test.body)))
			testkit.Requiref(t, !(response.Code != http.StatusForbidden || !strings.Contains(response.Body.String(), test.response)), "status=%d body=%s", response.Code, response.Body)
		})
	}
}
