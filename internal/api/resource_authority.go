package api

import (
	"net/http"
	"strings"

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
func acceptTenantResourceSpec(w http.ResponseWriter, proposed *model.AppSpec, current model.AppSpec, specPath string) bool {
	var conflictingFields, omitFields []string
	addConflicts := func(path string, fields []string) {
		if len(fields) == 0 {
			return
		}
		omitFields = append(omitFields, path)
		conflictingFields = append(conflictingFields, fields...)
	}

	path := specPath + ".resources"
	addConflicts(path, resourceSpecConflicts(path, proposed.Resources, current.Resources))
	path = specPath + ".right_sizing"
	addConflicts(path, rightSizingConflicts(path, proposed.RightSizing, current.RightSizing))
	if proposed.WorkloadClass != "" && model.NormalizeWorkloadClass(proposed.WorkloadClass) != model.EffectiveWorkloadClass(current) {
		path = specPath + ".workload_class"
		addConflicts(path, []string{path})
	}
	if proposed.Postgres != nil {
		var currentResources, currentRuntimeResources *model.ResourceSpec
		if current.Postgres != nil {
			currentResources = current.Postgres.Resources
			currentRuntimeResources = current.Postgres.RuntimeResources
		}
		path = specPath + ".postgres.resources"
		addConflicts(path, resourceSpecConflicts(path, proposed.Postgres.Resources, currentResources))
		path = specPath + ".postgres.runtime_resources"
		addConflicts(path, resourceSpecConflicts(path, proposed.Postgres.RuntimeResources, currentRuntimeResources))
	}
	if len(conflictingFields) > 0 {
		httpx.WriteJSON(w, http.StatusForbidden, httpx.ErrorResponse{
			Error: "Fugue manages these fields: " + strings.Join(conflictingFields, ", ") +
				". To use Fugue's allocation and policy, omit " + strings.Join(omitFields, ", ") + ".",
			Code:     "permission_denied",
			Category: "auth",
			Details: map[string]any{
				"conflicting_fields": conflictingFields,
				"omit_fields":        omitFields,
			},
		})
		return false
	}
	preservePlatformResourceSpec(proposed, current)
	return true
}

func resourceSpecConflicts(path string, proposed, current *model.ResourceSpec) []string {
	if proposed == nil {
		return nil
	}
	if current == nil {
		return []string{path}
	}
	var fields []string
	if proposed.CPUMilliCores != current.CPUMilliCores {
		fields = append(fields, path+".cpu_millicores")
	}
	if proposed.MemoryMebibytes != current.MemoryMebibytes {
		fields = append(fields, path+".memory_mebibytes")
	}
	if proposed.CPULimitMilliCores != current.CPULimitMilliCores {
		fields = append(fields, path+".cpu_limit_millicores")
	}
	if proposed.MemoryLimitMebibytes != current.MemoryLimitMebibytes {
		fields = append(fields, path+".memory_limit_mebibytes")
	}
	return fields
}

func rightSizingConflicts(path string, proposed, current *model.AppRightSizingSpec) []string {
	if proposed == nil {
		return nil
	}
	if current == nil {
		return []string{path}
	}
	var fields []string
	if proposed.Mode != current.Mode {
		fields = append(fields, path+".mode")
	}
	if proposed.WindowHours != current.WindowHours {
		fields = append(fields, path+".window_hours")
	}
	if proposed.MinSamples != current.MinSamples {
		fields = append(fields, path+".min_samples")
	}
	return fields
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
