package api

import (
	"net/http"

	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/store"
)

func canManageServiceResources(principal model.Principal) bool {
	return principal.IsPlatformAdmin() &&
		(principal.ActorType == model.ActorTypeBootstrap || principal.ActorType == model.ActorTypeAPIKey)
}

func writeManagedResourceForbidden(w http.ResponseWriter) {
	httpx.WriteError(w, http.StatusForbidden, "CPU, memory and right-sizing are managed by Fugue; a platform administrator key is required to change them")
}

func appResourceBaseline(app model.App) model.AppSpec {
	spec := app.Spec
	spec.Postgres = store.OwnedManagedPostgresSpec(app)
	return spec
}

// A full spec may echo the current allocation for compatibility with clients
// that edit a fetched spec. Omitted values always inherit Fugue's allocation.
func acceptTenantResourceSpec(w http.ResponseWriter, proposed *model.AppSpec, current model.AppSpec) bool {
	if (proposed.Resources != nil && !resourceSpecsEqual(proposed.Resources, current.Resources)) ||
		(proposed.RightSizing != nil && !appRightSizingEqual(current.RightSizing, proposed.RightSizing)) ||
		(proposed.WorkloadClass != "" && model.NormalizeWorkloadClass(proposed.WorkloadClass) != model.EffectiveWorkloadClass(current)) ||
		!postgresResourcesMatch(proposed.Postgres, current.Postgres) {
		writeManagedResourceForbidden(w)
		return false
	}
	preservePlatformResourceSpec(proposed, current)
	return true
}

func postgresResourcesMatch(proposed, current *model.AppPostgresSpec) bool {
	if proposed == nil || (proposed.Resources == nil && proposed.RuntimeResources == nil) {
		return true
	}
	return current != nil &&
		(proposed.Resources == nil || resourceSpecsEqual(proposed.Resources, current.Resources)) &&
		(proposed.RuntimeResources == nil || resourceSpecsEqual(proposed.RuntimeResources, current.RuntimeResources))
}

func preservePlatformResourceSpec(spec *model.AppSpec, current model.AppSpec) {
	spec.Resources = model.CloneResourceSpec(current.Resources)
	spec.WorkloadClass = current.WorkloadClass
	spec.RightSizing = nil
	if current.RightSizing != nil {
		policy := *current.RightSizing
		spec.RightSizing = &policy
	}
	spec.CPURequestTemplateMilliCores = current.CPURequestTemplateMilliCores
	spec.MemoryRequestTemplateMebibytes = current.MemoryRequestTemplateMebibytes
	spec.MemoryLimitTemplateMebibytes = current.MemoryLimitTemplateMebibytes
	if spec.Postgres == nil {
		return
	}
	spec.Postgres.Resources = nil
	// The Store reconciles the effective PostgreSQL target under its own lock.
	spec.Postgres.RuntimeResources = nil
	if current.Postgres != nil {
		spec.Postgres.Resources = model.CloneResourceSpec(current.Postgres.Resources)
	}
}

func allowPostgresResourceOverrides(w http.ResponseWriter, principal model.Principal, spec *model.AppPostgresSpec) bool {
	if canManageServiceResources(principal) || postgresResourcesMatch(spec, nil) {
		return true
	}
	writeManagedResourceForbidden(w)
	return false
}
