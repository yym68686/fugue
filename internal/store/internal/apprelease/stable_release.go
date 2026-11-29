package apprelease

import (
	"reflect"
	"strconv"
	"strings"
	"time"

	"fugue/internal/model"
	releasevalues "fugue/internal/releaseflow/contract"
	runtimepkg "fugue/internal/runtime"
)

const StableSyncActorID = "stable-release-sync"

func shouldSyncStableReleaseForCompletedDeploy(app model.App, op model.Operation) bool {
	if op.Type != model.OperationTypeDeploy || op.DesiredSpec == nil {
		return false
	}
	if strings.TrimSpace(app.ID) == "" || strings.TrimSpace(app.TenantID) == "" || strings.TrimSpace(app.Spec.Image) == "" {
		return false
	}
	return model.AppExposesPublicService(app.Spec)
}

func trafficPolicyAllowsStableReleaseAutoSync(app model.App, policy model.AppTrafficPolicy) bool {
	if model.AppSafeZeroDowntimeRolloutEnabled(app.Spec) {
		return false
	}
	return policy.CandidateWeight == 0
}

func StableReleaseForApp(app model.App, now time.Time, cloneSpec func(*model.AppSpec) *model.AppSpec) (model.AppRelease, bool) {
	upstreamURL := CurrentServiceURL(app)
	if upstreamURL == "" {
		return model.AppRelease{}, false
	}
	specSnapshot := cloneSpec(&app.Spec)
	return model.AppRelease{
		TenantID:         app.TenantID,
		AppID:            app.ID,
		Role:             model.AppReleaseRoleStable,
		SourceRef:        appStableReleaseSourceRef(app),
		ResolvedImageRef: strings.TrimSpace(app.Spec.Image),
		UpstreamURL:      upstreamURL,
		RuntimeID:        strings.TrimSpace(app.Spec.RuntimeID),
		Status:           model.AppReleaseStatusServing,
		SpecSnapshot:     specSnapshot,
		ReadyAt:          &now,
		PromotedAt:       &now,
		CreatedAt:        now,
		UpdatedAt:        now,
	}, true
}

func CurrentServiceURL(app model.App) string {
	namespace := strings.TrimSpace(runtimepkg.NamespaceForTenant(app.TenantID))
	serviceName := strings.TrimSpace(runtimepkg.RuntimeAppServiceName(app))
	if namespace == "" || serviceName == "" {
		return ""
	}
	port := 80
	if app.Route != nil && app.Route.ServicePort > 0 {
		port = app.Route.ServicePort
	} else if len(app.Spec.Ports) > 0 && app.Spec.Ports[0] > 0 {
		port = app.Spec.Ports[0]
	}
	return "http://" + serviceName + "." + namespace + ".svc.cluster.local:" + strconv.Itoa(port)
}

func appStableReleaseSourceRef(app model.App) string {
	if app.Source != nil {
		for _, source := range []string{app.Source.ImageRef, app.Source.RepoURL, app.Spec.Image} {
			if source = strings.TrimSpace(source); source != "" {
				return source
			}
		}
	}
	return strings.TrimSpace(app.Spec.Image)
}

func MatchesCurrentStable(release, desired model.AppRelease) bool {
	return !releasevalues.IsRetired(release) && strings.TrimSpace(release.TenantID) == strings.TrimSpace(desired.TenantID) &&
		strings.TrimSpace(release.AppID) == strings.TrimSpace(desired.AppID) &&
		strings.TrimSpace(release.SourceRef) == strings.TrimSpace(desired.SourceRef) &&
		strings.TrimSpace(release.ResolvedImageRef) == strings.TrimSpace(desired.ResolvedImageRef) &&
		strings.TrimSpace(release.UpstreamURL) == strings.TrimSpace(desired.UpstreamURL) &&
		strings.TrimSpace(release.RuntimeID) == strings.TrimSpace(desired.RuntimeID) &&
		reflect.DeepEqual(release.SpecSnapshot, desired.SpecSnapshot)
}

func StableTraffic(policy model.AppTrafficPolicy, stableReleaseID string, now time.Time) model.AppTrafficPolicy {
	policy.Mode = model.AppTrafficModeSingle
	policy.StableReleaseID = strings.TrimSpace(stableReleaseID)
	policy.CandidateReleaseID = ""
	policy.StableWeight = 100
	policy.CandidateWeight = 0
	policy.UpdatedByType = model.ActorTypeSystem
	policy.UpdatedByID = StableSyncActorID
	policy.UpdatedAt = now
	return policy
}
