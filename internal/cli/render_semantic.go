package cli

import (
	"fugue/internal/model"
	"io"
	"strconv"
	"strings"
)

func (c *CLI) renderAppStatus(client *Client, app model.App) error {
	tenantNames := c.loadTenantNames(client)
	projectNames := c.loadProjectNames(client, app.TenantID)
	runtimeNames := c.loadRuntimeNames(client)
	return writeAppStatusWithContext(c.stdout, app, tenantNames, projectNames, runtimeNames, c.showIDs())
}

func (c *CLI) renderProjectDetail(client *Client, project model.Project) error {
	var runtimeNames map[string]string
	if strings.TrimSpace(project.DefaultRuntimeID) != "" {
		runtimeNames = c.loadRuntimeNames(client)
	}
	return renderProjectWithContext(c.stdout, project, c.loadTenantNames(client), runtimeNames, c.showIDs())
}

func (c *CLI) renderRuntimeDetail(client *Client, runtimeObj model.Runtime) error {
	return renderRuntimeWithContext(c.stdout, runtimeObj, c.loadTenantNames(client), c.showIDs())
}

func (c *CLI) renderBackingServiceDetail(client *Client, service model.BackingService) error {
	projectNames := c.loadProjectNames(client, service.TenantID)
	var appNames map[string]string
	if strings.TrimSpace(service.OwnerAppID) != "" {
		appNames = c.loadAppNames(client)
	}
	var runtimeNames map[string]string
	if service.Spec.Postgres != nil && strings.TrimSpace(service.Spec.Postgres.RuntimeID) != "" {
		runtimeNames = c.loadRuntimeNames(client)
	}
	return renderBackingServiceWithContext(c.stdout, service, projectNames, appNames, runtimeNames, c.showIDs())
}

func (c *CLI) loadTenantNames(client *Client) map[string]string {
	tenantNames, err := c.visibleTenantNamesByID(client)
	if err != nil {
		c.progressf("warning=tenant inventory unavailable: %v", err)
		return nil
	}
	return tenantNames
}

func (c *CLI) loadProjectNames(client *Client, tenantID string) map[string]string {
	projects, err := client.ListProjects(strings.TrimSpace(tenantID))
	if err != nil {
		c.progressf("warning=project inventory unavailable: %v", err)
		return nil
	}
	return mapProjectNamesByID(projects)
}

func (c *CLI) loadRuntimeNames(client *Client) map[string]string {
	runtimes, err := client.ListRuntimes()
	if err != nil {
		c.progressf("warning=runtime inventory unavailable: %v", err)
		return nil
	}
	return mapRuntimeNames(runtimes)
}

func (c *CLI) loadAppNames(client *Client) map[string]string {
	apps, err := client.ListApps()
	if err != nil {
		c.progressf("warning=app inventory unavailable: %v", err)
		return nil
	}
	return mapAppNames(apps)
}

func renderProjectWithContext(w io.Writer, project model.Project, tenantNames, runtimeNames map[string]string, showIDs bool) error {
	tenantName := firstNonEmptyTrimmed(tenantNames[project.TenantID], project.TenantID)
	pairs := []string{"project", formatDisplayName(project.Name, project.ID, showIDs), "tenant", formatDisplayName(tenantName, project.TenantID, showIDs), "slug", project.Slug, "description", project.Description, "updated_at", formatTime(project.UpdatedAt)}
	if runtimeID := strings.TrimSpace(project.DefaultRuntimeID); runtimeID != "" {
		runtimeName := firstNonEmptyTrimmed(runtimeNames[runtimeID], runtimeID)
		pairs = append(pairs, "default_runtime", formatDisplayName(runtimeName, runtimeID, showIDs))
	}
	return writeKVs(w, pairs...)
}

func renderRuntimeWithContext(w io.Writer, runtimeObj model.Runtime, tenantNames map[string]string, showIDs bool) error {
	tenantName := firstNonEmptyTrimmed(tenantNames[runtimeObj.TenantID], runtimeObj.TenantID)
	publicOffer := "hidden"
	if runtimeObj.PublicOffer != nil {
		publicOffer = "published"
	}
	return writeKVs(w, "runtime", formatDisplayName(runtimeObj.Name, runtimeObj.ID, showIDs), "tenant", formatDisplayName(tenantName, runtimeObj.TenantID, showIDs), "type", runtimeObj.Type, "access_mode", runtimeObj.AccessMode, "pool_mode", runtimeObj.PoolMode, "status", runtimeObj.Status, "connection_mode", runtimeObj.ConnectionMode, "public_offer", publicOffer, "endpoint", runtimeObj.Endpoint, "cluster_node", runtimeObj.ClusterNodeName, "last_seen_at", formatOptionalTimePtr(runtimeObj.LastSeenAt), "updated_at", formatTime(runtimeObj.UpdatedAt))
}

func renderBackingServiceWithContext(w io.Writer, service model.BackingService, projectNames, appNames, runtimeNames map[string]string, showIDs bool) error {
	projectName := firstNonEmptyTrimmed(projectNames[service.ProjectID], service.ProjectID)
	ownerAppName := firstNonEmptyTrimmed(appNames[service.OwnerAppID], service.OwnerAppID)
	runtimeID := ""
	if service.Spec.Postgres != nil {
		runtimeID = strings.TrimSpace(service.Spec.Postgres.RuntimeID)
	}
	runtimeName := firstNonEmptyTrimmed(runtimeNames[runtimeID], runtimeID)
	pairs := []string{"service", formatDisplayName(service.Name, service.ID, showIDs), "project", formatDisplayName(projectName, service.ProjectID, showIDs), "owner_app", formatDisplayName(ownerAppName, service.OwnerAppID, showIDs), "type", service.Type, "provisioner", service.Provisioner, "status", service.Status, "description", service.Description, "runtime", formatDisplayName(runtimeName, runtimeID, showIDs), "current_resource_usage", formatResourceUsageSummary(service.CurrentResourceUsage), "updated_at", formatTime(service.UpdatedAt)}
	if service.Spec.Postgres != nil {
		resourceView, _ := backingServicePostgresResourcesForOutput(service)
		pairs = append(pairs, "database", service.Spec.Postgres.Database, "user", service.Spec.Postgres.User, "service_name", service.Spec.Postgres.ServiceName, "storage_size", service.Spec.Postgres.StorageSize, "desired_suspended", strconv.FormatBool(service.Spec.Postgres.Suspended), "bootstrap_resources_status", resourceView.Bootstrap.Status, "bootstrap_resources", formatPostgresResourceEnvelopeForOutput(resourceView.Bootstrap), "bootstrap_resources_missing", strings.Join(resourceView.Bootstrap.MissingFields, ","), "bootstrap_resources_issues", strings.Join(resourceView.Bootstrap.Issues, ","), "runtime_resources_status", resourceView.Runtime.Status, "runtime_resources", formatPostgresResourceEnvelopeForOutput(resourceView.Runtime), "runtime_resources_missing", strings.Join(resourceView.Runtime.MissingFields, ","), "runtime_resources_issues", strings.Join(resourceView.Runtime.Issues, ","), "live_resources_status", resourceView.Live.Status)
		appendIf(&pairs, service.Spec.Postgres.Instances > 0, "instances", formatInt(service.Spec.Postgres.Instances))
		appendIf(&pairs, service.Spec.Postgres.SynchronousReplicas > 0, "sync_replicas", formatInt(service.Spec.Postgres.SynchronousReplicas))
		runtimePhase := "unknown"
		runtimeInstances := "unknown"
		runtimeMessage := ""
		if service.RuntimeStatus != nil {
			runtimePhase = firstNonEmptyTrimmed(service.RuntimeStatus.Phase, runtimePhase)
			runtimeInstances = strconv.Itoa(service.RuntimeStatus.ReadyInstances) + "/" + strconv.Itoa(service.RuntimeStatus.DesiredInstances)
			runtimeMessage = service.RuntimeStatus.Message
		}
		pairs = append(pairs, "runtime_status_phase", runtimePhase, "runtime_status_instances", runtimeInstances, "runtime_status_message", runtimeMessage)
	}
	return writeKVs(w, pairs...)
}

func formatInt(value int) string {
	return strconv.Itoa(value)
}
