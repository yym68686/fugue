package auth

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"fugue/internal/hostenrollment"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/platformcontrol"
	storecontract "fugue/internal/store/contract"
	"fugue/internal/workloadidentity"
)

type contextKey string

const principalContextKey contextKey = "principal"

const platformComponentIdentityContextKey contextKey = "platform-component-identity"

type requestTimingObserverKey struct{}

// WithRequestTimingObserver measures authentication without recording or
// caching credentials, decisions or principal data.
func WithRequestTimingObserver(ctx context.Context, observe func(time.Duration)) context.Context {
	if observe == nil {
		return ctx
	}
	return context.WithValue(ctx, requestTimingObserverKey{}, observe)
}

type CredentialStore interface {
	GetTenant(string) (model.Tenant, error)
	AuthenticateAPIKey(string) (model.Principal, error)
	AuthenticateRuntimeKey(string) (model.Runtime, model.Principal, error)
	AuthenticateNodeUpdater(string) (model.NodeUpdater, model.Principal, error)
}

type workloadAuthorizationStore interface {
	ReadWorkloadIdentity(context.Context, string) (workloadidentity.Claims, error)
	WorkloadControlsChild(context.Context, model.Principal, string) (bool, error)
}

type apiRejectionObserverKey struct{}

// WithAPIRejectionObserver allows the request owner to record a denied
// authenticated request without delegating the authorization decision.
func WithAPIRejectionObserver(ctx context.Context, observe func(http.ResponseWriter, *http.Request, model.Principal)) context.Context {
	return context.WithValue(ctx, apiRejectionObserverKey{}, observe)
}

func rejectAuthenticatedAPIRequest(w http.ResponseWriter, r *http.Request, p model.Principal, message string) {
	if observe, ok := r.Context().Value(apiRejectionObserverKey{}).(func(http.ResponseWriter, *http.Request, model.Principal)); ok {
		observe(w, r, p)
	}
	http.Error(w, message, http.StatusForbidden)
}

type Authenticator struct {
	store                            CredentialStore
	BootstrapAdminKey                string
	WorkloadIdentitySigningKey       string
	PlatformComponentIdentityKeyring platformcontrol.PlatformComponentIdentityKeyring
	EdgeRouteIntentIdentityKeyring   platformcontrol.PlatformComponentIdentityKeyring
}

func New(store CredentialStore, bootstrapAdminKey string) *Authenticator {
	return &Authenticator{
		store:             store,
		BootstrapAdminKey: bootstrapAdminKey,
	}
}

// Worker credentials can only poll or report on their own project. Do not
// let a scoped build identity inherit tenant-wide read access.
func packageWorkerAllowed(p model.Principal, r *http.Request) bool {
	for scope := range p.Scopes {
		if !strings.HasPrefix(scope, "package.worker:") {
			continue
		}
		fields := strings.Split(scope, ":")
		return len(p.Scopes) == 1 && len(fields) == 3 && r.Method == http.MethodPost &&
			r.PathValue("id") == fields[1] && r.URL.Path == "/v1/projects/"+fields[1]+"/package-releases/worker"
	}
	return true
}

const JobRunScopePrefix = "job.run."

// The ordinary tenant API includes routes for all authenticated identities.
// A job key must not implicitly gain any of those ambient capabilities.
func jobKeyAllowed(p model.Principal, r *http.Request) bool {
	for scope := range p.Scopes {
		if !strings.HasPrefix(scope, JobRunScopePrefix) {
			continue
		}
		if len(p.Scopes) != 1 || len(scope) == len(JobRunScopePrefix) || p.ActorType != model.ActorTypeAPIKey {
			return false
		}
		switch r.Pattern {
		case "GET /v1/jobs", "POST /v1/jobs", "GET /v1/jobs/{id}", "GET /v1/jobs/{id}/logs":
			return true
		default:
			return false
		}
	}
	return true
}

func (a *Authenticator) Optional(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		principal, err := a.authenticateRequest(r)
		grant, invalid := hostenrollment.FleetAccess(principal)
		if err == nil && invalid == nil && !grant.Active() && packageWorkerAllowed(principal, r) && jobKeyAllowed(principal, r) {
			r = r.WithContext(context.WithValue(r.Context(), principalContextKey, principal))
		}
		next.ServeHTTP(w, r)
	})
}

func (a *Authenticator) RequireAPI(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		principal, err := a.authenticateRequest(r)
		if err != nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		grant, invalid := hostenrollment.FleetAccess(principal)
		if invalid != nil || grant.Active() && !fleetRequestAllowed(grant, r) {
			rejectAuthenticatedAPIRequest(w, r, principal, "Fleet key is restricted to its host release")
			return
		}
		if !jobKeyAllowed(principal, r) {
			rejectAuthenticatedAPIRequest(w, r, principal, "job key is restricted to one app's jobs")
			return
		}
		if !packageWorkerAllowed(principal, r) {
			rejectAuthenticatedAPIRequest(w, r, principal, "worker credential is restricted to one project target")
			return
		}
		if principal.ActorType == model.ActorTypeRuntime {
			rejectAuthenticatedAPIRequest(w, r, principal, "runtime credentials cannot access this endpoint")
			return
		}
		if principal.ActorType == model.ActorTypeNodeUpdater {
			rejectAuthenticatedAPIRequest(w, r, principal, "node updater credentials cannot access this endpoint")
			return
		}
		if principal.ActorType == model.ActorTypeWorkload && !a.allowWorkloadAPIRequest(r, principal) {
			rejectAuthenticatedAPIRequest(w, r, principal, "workload credentials cannot access this endpoint")
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), principalContextKey, principal)))
	})
}

func (a *Authenticator) RequireRuntime(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		principal, err := a.authenticateRequest(r)
		if err != nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if principal.ActorType != model.ActorTypeRuntime {
			http.Error(w, "runtime credentials required", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), principalContextKey, principal)))
	})
}

func (a *Authenticator) RequireNodeUpdater(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		principal, err := a.authenticateRequest(r)
		if err != nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if principal.ActorType != model.ActorTypeNodeUpdater {
			http.Error(w, "node updater credentials required", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), principalContextKey, principal)))
	})
}

func (a *Authenticator) RequirePlatformComponent(next http.Handler) http.Handler {
	var keyring platformcontrol.PlatformComponentIdentityKeyring
	if a != nil {
		keyring = a.PlatformComponentIdentityKeyring
	}
	return a.requirePlatformComponentWithKeyring(next, keyring)
}

// RequireEdgeRouteIntentComponent uses a distinct keyring whose credentials
// cannot authenticate other platform-component endpoints.
func (a *Authenticator) RequireEdgeRouteIntentComponent(next http.Handler) http.Handler {
	var keyring platformcontrol.PlatformComponentIdentityKeyring
	if a != nil {
		keyring = a.EdgeRouteIntentIdentityKeyring
	}
	return a.requirePlatformComponentWithKeyring(next, keyring)
}

func (a *Authenticator) requirePlatformComponentWithKeyring(next http.Handler, keyring platformcontrol.PlatformComponentIdentityKeyring) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		claims, err := authenticatePlatformComponentRequest(r, keyring, time.Now().UTC())
		if err != nil {
			httpx.WriteError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		if claims.HostShadowReleaseID != "" && !strings.HasPrefix(claims.CredentialID, hostenrollment.CredentialPrefix) {
			httpx.WriteError(w, http.StatusForbidden, "shadow credential requires an enrolled host")
			return
		}
		if strings.HasPrefix(claims.CredentialID, hostenrollment.CredentialPrefix) {
			read := r.Method == http.MethodGet && r.URL.Path == "/v1/platform-state/consumers/assignment" && r.URL.RawQuery == "serving_only=true"
			report := r.Method == http.MethodPost && r.URL.Path == "/v1/platform-state/consumers/trusted-heartbeat" && r.URL.RawQuery == ""
			if claims.HostShadowReleaseID != "" {
				read = false
				report = r.Method == http.MethodPost && r.URL.Path == "/v1/platform-state/consumers/shadow-heartbeat" && r.URL.RawQuery == ""
			}
			if (!read && !report) || claims.Component != model.PlatformConsumerComponentEdgeWorker || claims.ScopeKey != "global" || claims.AuthorityID != "" || claims.WorkerEnrollmentID != "" || claims.WorkerFrontServiceUID != "" {
				httpx.WriteError(w, http.StatusForbidden, "host credential does not authorize this observation")
				return
			}
		}
		ctx := context.WithValue(r.Context(), platformComponentIdentityContextKey, claims)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func PrincipalFromContext(ctx context.Context) (model.Principal, bool) {
	principal, ok := ctx.Value(principalContextKey).(model.Principal)
	return principal, ok
}

func PlatformComponentIdentityFromContext(ctx context.Context) (platformcontrol.PlatformComponentIdentityClaims, bool) {
	claims, ok := ctx.Value(platformComponentIdentityContextKey).(platformcontrol.PlatformComponentIdentityClaims)
	return claims, ok
}

func authenticatePlatformComponentRequest(r *http.Request, keyring platformcontrol.PlatformComponentIdentityKeyring, now time.Time) (platformcontrol.PlatformComponentIdentityClaims, error) {
	secret, err := bearerTokenFromRequest(r)
	if err != nil {
		return platformcontrol.PlatformComponentIdentityClaims{}, err
	}
	return platformcontrol.ParsePlatformComponentIdentity(keyring, secret, now)
}

func (a *Authenticator) authenticateRequest(r *http.Request) (model.Principal, error) {
	principal, err := a.authenticateCredential(r)
	if err != nil || principal.TenantID == "" {
		return principal, err
	}
	tenant, err := a.store.GetTenant(principal.TenantID)
	if err != nil || tenant.Status == model.TenantStatusAccessHeld {
		return model.Principal{}, errors.New("tenant access unavailable")
	}
	return principal, nil
}

func (a *Authenticator) authenticateCredential(r *http.Request) (model.Principal, error) {
	if observe, ok := r.Context().Value(requestTimingObserverKey{}).(func(time.Duration)); ok {
		started := time.Now()
		defer func() { observe(time.Since(started)) }()
	}
	secret, err := bearerTokenFromRequest(r)
	if err != nil {
		return model.Principal{}, err
	}

	if secret == a.BootstrapAdminKey {
		return model.Principal{
			ActorType: model.ActorTypeBootstrap,
			ActorID:   "bootstrap-admin",
			Scopes: map[string]struct{}{
				"platform.admin": {},
			},
		}, nil
	}

	if workloadidentity.IsToken(secret) {
		claims, err := workloadidentity.Parse(a.WorkloadIdentitySigningKey, secret)
		if err != nil {
			return model.Principal{}, err
		}
		st, ok := a.store.(workloadAuthorizationStore)
		if !ok {
			return model.Principal{}, workloadidentity.ErrInvalidToken
		}
		current, err := st.ReadWorkloadIdentity(r.Context(), claims.AppID)
		if err != nil || current.Mode != claims.Mode || current.Generation != claims.Generation ||
			current.TenantID != claims.TenantID || current.ProjectID != claims.ProjectID || current.AppID != claims.AppID {
			return model.Principal{}, workloadidentity.ErrInvalidToken
		}
		scopes := map[string]struct{}{"app.read": {}}
		if claims.Mode == workloadidentity.ModeChildManager {
			scopes["app.write"], scopes["app.deploy"], scopes["app.delete"] = struct{}{}, struct{}{}, struct{}{}
		}
		return model.Principal{
			ActorType:          model.ActorTypeWorkload,
			ActorID:            claims.AppID,
			TenantID:           claims.TenantID,
			ProjectID:          claims.ProjectID,
			AppID:              claims.AppID,
			WorkloadMode:       claims.Mode,
			WorkloadGeneration: claims.Generation,
			Scopes:             scopes,
		}, nil
	}

	principal, err := a.store.AuthenticateAPIKey(secret)
	if err == nil {
		return principal, nil
	}
	if !errors.Is(err, storecontract.ErrNotFound) {
		return model.Principal{}, err
	}

	_, runtimePrincipal, err := a.store.AuthenticateRuntimeKey(secret)
	if err == nil {
		return runtimePrincipal, nil
	}
	if !errors.Is(err, storecontract.ErrNotFound) {
		return model.Principal{}, err
	}

	_, nodeUpdaterPrincipal, err := a.store.AuthenticateNodeUpdater(secret)
	if err == nil {
		return nodeUpdaterPrincipal, nil
	}

	return model.Principal{}, errors.New("invalid credentials")
}

func bearerTokenFromRequest(r *http.Request) (string, error) {
	if r == nil {
		return "", errors.New("request is required")
	}
	authz := strings.TrimSpace(r.Header.Get("Authorization"))
	if authz == "" {
		return "", errors.New("missing authorization header")
	}
	parts := strings.SplitN(authz, " ", 2)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return "", errors.New("invalid authorization header")
	}
	secret := strings.TrimSpace(parts[1])
	if secret == "" {
		return "", errors.New("empty bearer token")
	}
	return secret, nil
}

// Check only registered exact route patterns; a project match is not a
// resource grant and a new app endpoint is denied unless explicitly added.
func (a *Authenticator) allowWorkloadAPIRequest(r *http.Request, p model.Principal) bool {
	manager := p.WorkloadMode == workloadidentity.ModeChildManager
	switch r.Pattern {
	case "GET /v1/apps":
		return r.Method == http.MethodGet
	case "POST /v1/apps/import-image":
		return manager
	case "GET /v1/apps/{id}":
		if r.PathValue("id") == p.AppID {
			return r.Method == http.MethodGet
		}
		if r.Method != http.MethodGet {
			return false
		}
	case "DELETE /v1/apps/{id}", "POST /v1/apps/{id}/restart":
	case "GET /v1/apps/{id}/filesystem/tree", "GET /v1/apps/{id}/filesystem/file":
		if r.PathValue("id") == p.AppID {
			return r.Method == http.MethodGet
		}
		if r.Method != http.MethodGet {
			return false
		}
	case "PUT /v1/apps/{id}/filesystem/file", "POST /v1/apps/{id}/filesystem/directory", "DELETE /v1/apps/{id}/filesystem":
	default:
		return false
	}
	st, ok := a.store.(workloadAuthorizationStore)
	if !ok || !manager {
		return false
	}
	allowed, err := st.WorkloadControlsChild(r.Context(), p, r.PathValue("id"))
	return err == nil && allowed
}
