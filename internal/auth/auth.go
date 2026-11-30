package auth

import (
	"context"
	"crypto/subtle"
	"errors"
	"net/http"
	"strings"
	"time"

	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/platformcontrol"
	storecontract "fugue/internal/store/contract"
	"fugue/internal/workloadidentity"
)

type contextKey string

const principalContextKey contextKey = "principal"

const platformComponentIdentityContextKey contextKey = "platform-component-identity"

const CapacityRecoveryObserverScope = "edge.capacity.recovery.observe"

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

type Authenticator struct {
	store                            CredentialStore
	BootstrapAdminKey                string
	WorkloadIdentitySigningKey       string
	PlatformComponentIdentityKeyring platformcontrol.PlatformComponentIdentityKeyring
	EdgeRouteIntentIdentityKeyring   platformcontrol.PlatformComponentIdentityKeyring
	ParticipationObserverKeyring     platformcontrol.PlatformComponentIdentityKeyring
}

func New(store CredentialStore, bootstrapAdminKey string) *Authenticator {
	return &Authenticator{
		store:             store,
		BootstrapAdminKey: bootstrapAdminKey,
	}
}

func (a *Authenticator) Optional(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		principal, err := a.authenticateRequest(r)
		if err == nil && !isCapacityRecoveryCredential(principal) {
			r = r.WithContext(context.WithValue(r.Context(), principalContextKey, principal))
		}
		next.ServeHTTP(w, r)
	})
}

func (a *Authenticator) RequireAPI(next http.Handler) http.Handler {
	return a.requireAPI(next, false)
}

// RequireCapacityRecoveryObserver admits the route-specific credential. The
// handler still checks the active observer mode and the configured key ID.
func (a *Authenticator) RequireCapacityRecoveryObserver(next http.Handler) http.Handler {
	return a.requireAPI(next, true)
}

func isCapacityRecoveryCredential(principal model.Principal) bool {
	_, found := principal.Scopes[CapacityRecoveryObserverScope]
	return found
}

func (a *Authenticator) requireAPI(next http.Handler, capacityRecoveryRoute bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		principal, err := a.authenticateRequest(r)
		if err != nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if principal.ActorType == model.ActorTypeRuntime {
			http.Error(w, "runtime credentials cannot access this endpoint", http.StatusForbidden)
			return
		}
		if principal.ActorType == model.ActorTypeNodeUpdater {
			http.Error(w, "node updater credentials cannot access this endpoint", http.StatusForbidden)
			return
		}
		if !capacityRecoveryRoute && isCapacityRecoveryCredential(principal) {
			http.Error(w, "capacity recovery credentials cannot access this endpoint", http.StatusForbidden)
			return
		}
		if principal.ActorType == model.ActorTypeWorkload && !allowWorkloadAPIRequest(r) {
			http.Error(w, "workload credentials cannot access this endpoint", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), principalContextKey, principal)))
	})
}

// MatchesAPIKeySHA256 pins the bearer independently of its database ID,
// which is preserved when an API key is rotated.
func MatchesAPIKeySHA256(r *http.Request, expected string) bool {
	if len(expected) != 64 {
		return false
	}
	secret, err := bearerTokenFromRequest(r)
	return err == nil && subtle.ConstantTimeCompare([]byte(model.HashSecret(secret)), []byte(expected)) == 1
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

func (a *Authenticator) RequireParticipationObserver(next http.Handler) http.Handler {
	var keyring platformcontrol.PlatformComponentIdentityKeyring
	if a != nil {
		keyring = a.ParticipationObserverKeyring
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

	if claims, err := workloadidentity.Parse(a.WorkloadIdentitySigningKey, secret); err == nil {
		scopes := make(map[string]struct{}, len(claims.Scopes))
		for _, scope := range claims.Scopes {
			scope = strings.TrimSpace(scope)
			if scope == "" {
				continue
			}
			scopes[scope] = struct{}{}
		}
		return model.Principal{
			ActorType: model.ActorTypeWorkload,
			ActorID:   strings.TrimSpace(claims.AppID),
			TenantID:  strings.TrimSpace(claims.TenantID),
			ProjectID: strings.TrimSpace(claims.ProjectID),
			AppID:     strings.TrimSpace(claims.AppID),
			Scopes:    scopes,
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

func allowWorkloadAPIRequest(r *http.Request) bool {
	path := strings.TrimSpace(r.URL.Path)
	switch {
	case path == "/v1/apps":
		return r.Method == http.MethodGet || r.Method == http.MethodPost
	case path == "/v1/apps/import-image":
		return r.Method == http.MethodPost
	}

	segments := strings.Split(strings.Trim(path, "/"), "/")
	if len(segments) < 3 || segments[0] != "v1" || segments[1] != "apps" || strings.TrimSpace(segments[2]) == "" {
		return false
	}
	if len(segments) == 3 {
		return r.Method == http.MethodGet || r.Method == http.MethodDelete
	}
	if len(segments) == 4 && segments[3] == "restart" {
		return r.Method == http.MethodPost
	}
	if len(segments) == 5 && segments[3] == "filesystem" {
		switch segments[4] {
		case "file":
			return r.Method == http.MethodGet || r.Method == http.MethodPut
		case "tree":
			return r.Method == http.MethodGet
		}
	}
	return false
}
