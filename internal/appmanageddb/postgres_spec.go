package appmanageddb

import (
	"strings"

	"fugue/internal/model"
)

// OwnedPostgresSpec returns a detached, normalized spec for the application's
// own managed database. A legacy binding without an owner is the last fallback.
func OwnedPostgresSpec(app model.App) *model.AppPostgresSpec {
	if app.Spec.Postgres != nil {
		normalized := NormalizePostgresSpec(app.Name, app.Spec.RuntimeID, *app.Spec.Postgres)
		return &normalized
	}
	appID := strings.TrimSpace(app.ID)
	for _, service := range app.BackingServices {
		if strings.TrimSpace(service.OwnerAppID) == appID && IsActiveManagedPostgres(service) && service.Spec.Postgres != nil {
			normalized := NormalizePostgresSpec(app.Name, app.Spec.RuntimeID, *service.Spec.Postgres)
			return &normalized
		}
	}
	for _, service := range app.BackingServices {
		owner := strings.TrimSpace(service.OwnerAppID)
		if (owner == "" || owner == appID) && app.HasServiceBinding(service.ID) && IsActiveManagedPostgres(service) && service.Spec.Postgres != nil {
			normalized := NormalizePostgresSpec(app.Name, app.Spec.RuntimeID, *service.Spec.Postgres)
			return &normalized
		}
	}
	return nil
}

// IsActiveManagedPostgres identifies managed, non-deleted Postgres services.
func IsActiveManagedPostgres(service model.BackingService) bool {
	return strings.EqualFold(strings.TrimSpace(service.Type), model.BackingServiceTypePostgres) &&
		!strings.EqualFold(strings.TrimSpace(service.Status), model.BackingServiceStatusDeleted) && IsManagedService(service)
}

func ServiceResourceName(name string) string {
	name = model.Slugify(name)
	if len(name) > 50 {
		return name[:50]
	}
	return name
}

// NewPostgresServiceName is used only before a managed database has an identity.
func NewPostgresServiceName(appName, explicit string) string {
	return model.NewPostgresClusterName(explicit, model.Slugify(appName)+"-postgres")
}

func NormalizePostgresSpec(appName, appRuntimeID string, spec model.AppPostgresSpec) model.AppPostgresSpec {
	out := *model.CloneAppPostgresSpec(&spec)
	resourceName := ServiceResourceName(appName)
	out.Image = model.NormalizeManagedPostgresImage(out.Image)
	if strings.TrimSpace(out.Database) == "" {
		out.Database = resourceName
	}
	if strings.TrimSpace(out.User) == "" {
		out.User = model.DefaultManagedPostgresUser(appName)
	}
	out.ServiceName = model.NormalizePostgresServiceName(out.ServiceName, model.DNS1035Label(resourceName+"-postgres", "postgres"))
	out.RuntimeID = strings.TrimSpace(out.RuntimeID)
	if out.RuntimeID == "" {
		out.RuntimeID = strings.TrimSpace(appRuntimeID)
	}
	out.FailoverTargetRuntimeID = strings.TrimSpace(out.FailoverTargetRuntimeID)
	out.PrimaryNodeName = strings.TrimSpace(out.PrimaryNodeName)
	if strings.TrimSpace(out.StorageSize) == "" {
		out.StorageSize = model.DefaultManagedPostgresStorageSize
	}
	out.StorageClassName = strings.TrimSpace(out.StorageClassName)
	if out.Instances <= 0 {
		out.Instances = 1
	}
	if out.FailoverTargetRuntimeID != "" && out.Instances < 2 {
		out.Instances = 2
	}
	if out.SynchronousReplicas < 0 {
		out.SynchronousReplicas = 0
	}
	if out.FailoverTargetRuntimeID != "" && out.SynchronousReplicas < 1 {
		out.SynchronousReplicas = 1
	}
	if out.SynchronousReplicas >= out.Instances {
		out.SynchronousReplicas = out.Instances - 1
	}
	fallback := model.DefaultManagedPostgresResources()
	resources, valid := NormalizePostgresResources(out.Resources, fallback)
	if !valid {
		resources = &fallback
	}
	out.Resources = resources
	return out
}

// NormalizePostgresResources fills request defaults and rejects impossible
// requests. It never changes the caller's spec or writes persistence state.
func NormalizePostgresResources(spec *model.ResourceSpec, defaults model.ResourceSpec) (*model.ResourceSpec, bool) {
	if spec == nil {
		return &defaults, true
	}
	out := *spec
	if out.CPUMilliCores < 0 || out.MemoryMebibytes < 0 || out.CPULimitMilliCores < 0 || out.MemoryLimitMebibytes < 0 {
		return nil, false
	}
	if out.CPUMilliCores == 0 {
		out.CPUMilliCores = defaults.CPUMilliCores
	}
	if out.MemoryMebibytes == 0 {
		out.MemoryMebibytes = defaults.MemoryMebibytes
	}
	if out.CPULimitMilliCores > 0 && out.CPULimitMilliCores < out.CPUMilliCores {
		return nil, false
	}
	if out.MemoryLimitMebibytes > 0 && out.MemoryLimitMebibytes < out.MemoryMebibytes {
		return nil, false
	}
	if out.CPUMilliCores <= 0 || out.MemoryMebibytes <= 0 {
		return nil, false
	}
	return &out, true
}
