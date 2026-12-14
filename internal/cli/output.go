package cli

import (
	"encoding/json"
	"fmt"
	"fugue/internal/model"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"
)

func writeJSON(w io.Writer, value any) error {
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

func writeStringMap(w io.Writer, values map[string]string) error {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		if _, err := fmt.Fprintf(w, "%s=%s\n", key, values[key]); err != nil {
			return err
		}
	}
	return nil
}

func writeAppTable(w io.Writer, apps []model.App) error {
	return writeAppTableWithRuntimeNames(w, apps, nil, false)
}

func writeAppTableWithRuntimeNames(w io.Writer, apps []model.App, runtimeNames map[string]string, showIDs bool) error {
	return writeTabTable(w,
		"APP\tSTATUS\tREPLICAS\tRUNTIME\tUSAGE\tURL\tDETAIL", func(tw *errWriter) {
			for _, app := range apps {
				phase, currentReplicas, runtimeID, lastMessage := appObservedDisplayProjection(app)
				replicaDisplay := currentReplicas
				if runtimeID == "" {
					runtimeID = strings.TrimSpace(app.Spec.RuntimeID)
				}
				url := ""
				if app.Route != nil {
					url = strings.TrimSpace(app.Route.PublicURL)
				}
				runtimeName := firstNonEmptyTrimmed(runtimeNames[runtimeID], runtimeID)
				tw.Printf("%s\t%s\t%d\t%s\t%s\t%s\t%s\n",
					formatDisplayName(app.Name, app.ID, showIDs),
					phase,
					replicaDisplay,
					formatDisplayName(runtimeName, runtimeID, showIDs),
					formatResourceUsageSummary(app.CurrentResourceUsage),
					url,
					formatAppListDetail(lastMessage))
			}
		})
}

func formatAppListDetail(message string) string {
	message = strings.TrimSpace(message)
	if message == "" {
		return ""
	}
	const maxLen = 96
	if len(message) <= maxLen {
		return message
	}
	return strings.TrimSpace(message[:maxLen-3]) + "..."
}

func writeDomainTable(w io.Writer, domains []model.AppDomain) error {
	sorted := append([]model.AppDomain(nil), domains...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].Hostname < sorted[j].Hostname
	})
	return writeTabTable(w,
		"HOSTNAME\tSTATUS\tMODE\tDNS\tTLS\tTARGET\tUPDATED", func(tw *errWriter) {
			for _, domain := range sorted {
				tw.Printf("%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
					domain.Hostname,
					strings.TrimSpace(domain.Status),
					strings.TrimSpace(domain.DNSMode),
					strings.TrimSpace(domain.DNSStatus),
					strings.TrimSpace(domain.TLSStatus),
					strings.TrimSpace(domain.RouteTarget),
					formatTime(domain.UpdatedAt))
			}
		})
}

func writeAppFileTable(w io.Writer, files []model.AppFile) error {
	sorted := append([]model.AppFile(nil), files...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].Path < sorted[j].Path
	})
	return writeTabTable(w,
		"PATH\tSECRET\tMODE\tBYTES", func(tw *errWriter) {
			for _, appFile := range sorted {
				tw.Printf("%s\t%t\t%s\t%d\n",
					appFile.Path,
					appFile.Secret,
					formatFileMode(appFile.Mode),
					len(appFile.Content))
			}
		})
}

func writeWorkspaceTree(w io.Writer, tree appFilesystemTreeResponse) error {
	return writeTabTable(w,
		"NAME\tTYPE\tSIZE\tMODE\tMODIFIED\tPATH", func(tw *errWriter) {
			for _, entry := range tree.Entries {
				tw.Printf("%s\t%s\t%d\t%s\t%s\t%s\n",
					entry.Name,
					entry.Kind,
					entry.Size,
					formatFileMode(entry.Mode),
					formatTime(entry.ModifiedAt),
					entry.Path)
			}
		})
}

func writeMultiAppSummary(w io.Writer, apps []model.App) error {
	sorted := append([]model.App(nil), apps...)
	sort.Slice(sorted, func(i, j int) bool {
		return strings.Compare(sorted[i].Name, sorted[j].Name) < 0
	})
	return writeAppTable(w, sorted)
}

func writeAppStatusWithContext(w io.Writer, app model.App, tenantNames, projectNames, runtimeNames map[string]string, showIDs bool) error {
	url := ""
	if app.Route != nil {
		url = strings.TrimSpace(app.Route.PublicURL)
	}
	phase, currentReplicas, runtimeID, _ := appObservedDisplayProjection(app)
	observed := app.ObservedStatus
	if runtimeID == "" {
		runtimeID = strings.TrimSpace(app.Spec.RuntimeID)
	}
	sourceType := ""
	if app.Source != nil {
		sourceType = strings.TrimSpace(app.Source.Type)
	}
	failoverTarget := ""
	if app.Spec.Failover != nil {
		failoverTarget = strings.TrimSpace(app.Spec.Failover.TargetRuntimeID)
	}
	workspaceRoot := ""
	if app.Spec.Workspace != nil {
		workspaceRoot = strings.TrimSpace(app.Spec.Workspace.MountPath)
	}
	postgresRuntime := appPostgresRuntimeID(app)
	tenantName := firstNonEmptyTrimmed(tenantNames[app.TenantID], app.TenantID)
	projectName := firstNonEmptyTrimmed(projectNames[app.ProjectID], app.ProjectID)
	runtimeName := firstNonEmptyTrimmed(runtimeNames[runtimeID], runtimeID)
	failoverTargetName := firstNonEmptyTrimmed(runtimeNames[failoverTarget], failoverTarget)
	postgresRuntimeName := firstNonEmptyTrimmed(runtimeNames[postgresRuntime], postgresRuntime)
	pairs := []string{"app", formatDisplayName(app.Name, app.ID, showIDs), "tenant", formatDisplayName(tenantName, app.TenantID, showIDs), "project", formatDisplayName(projectName, app.ProjectID, showIDs), "phase", phase, "desired_replicas", fmt.Sprintf("%d", app.Spec.Replicas), "current_replicas", fmt.Sprintf("%d", currentReplicas), "runtime", formatDisplayName(runtimeName, runtimeID, showIDs), "source", sourceType, "source_ref", sourceRef(app.Source), "failover_target_runtime", formatDisplayName(failoverTargetName, failoverTarget, showIDs), "workspace_root", workspaceRoot, "postgres_runtime", formatDisplayName(postgresRuntimeName, postgresRuntime, showIDs), "current_resource_usage", formatResourceUsageSummary(app.CurrentResourceUsage), "image_mirror_limit", formatImageMirrorLimit(app.Spec.ImageMirrorLimit), "bindings", fmt.Sprintf("%d", len(app.Bindings)), "last_operation_id", app.Status.LastOperationID, "last_message", app.Status.LastMessage, "url", url, "effective_release_started_at", formatModeTime(app.Status.CurrentReleaseStartedAt), "effective_release_ready_at", formatModeTime(app.Status.CurrentReleaseReadyAt), "updated_at", formatTime(app.UpdatedAt)}
	if x := app.ReleaseExplanation; x != nil {
		pairs = append(pairs, "last_operation_status", x.OperationStatus, "operation_started_at", formatModeTime(x.OperationStartedAt), "operation_completed_at", formatModeTime(x.OperationCompletedAt), "observed_release", x.RuntimeReleaseID, "traffic_target", x.StableReleaseID, "policy_updated_at", formatModeTime(x.PolicyUpdatedAt), "edge_verified_at", formatModeTime(x.EdgeVerifiedAt), "request_evidence", x.RequestEvidence, "first_unmet", x.FirstUnmet, "category", x.Category, "next", x.Next)
	}
	if observed != nil {
		pairs = append(pairs, "observed_fresh", fmt.Sprintf("%t", observed.Fresh), "observed_at", formatTime(observed.ObservedAt), "observed_cluster_id", observed.ClusterID, "observed_generation", fmt.Sprintf("%d/%d", observed.ObservedGeneration, observed.Generation), "observed_evidence_source", observed.EvidenceSource, "observed_evidence_sources", strings.Join(observed.EvidenceSources, ","), "observed_reason", observed.Reason, "observed_invariant_violations", strings.Join(observed.InvariantViolations, ","))
		if observed.RuntimeObjectPresent != nil {
			pairs = append(pairs, "runtime_object_present", fmt.Sprintf("%t", *observed.RuntimeObjectPresent))
		}
		if observed.NamespacePresent != nil {
			pairs = append(pairs, "namespace_present", fmt.Sprintf("%t", *observed.NamespacePresent))
		}
		if observed.ServicePresent != nil {
			pairs = append(pairs, "service_present", fmt.Sprintf("%t", *observed.ServicePresent))
		}
		if observed.EndpointPresent != nil {
			pairs = append(pairs, "endpoint_present", fmt.Sprintf("%t", *observed.EndpointPresent))
		}
		if observed.EndpointReady != nil {
			pairs = append(pairs, "endpoint_ready", fmt.Sprintf("%t", *observed.EndpointReady))
		}
		if observed.PhysicalReplicas != nil {
			pairs = append(pairs, "physical_replicas", fmt.Sprintf("%d", *observed.PhysicalReplicas))
		}
		if observed.ImagePresent != nil {
			pairs = append(pairs, "image_present", fmt.Sprintf("%t", *observed.ImagePresent))
		}
	}
	if failure := app.Status.LastFailedOperation; failure != nil {
		pairs = append(pairs, "last_failed_operation_id", failure.ID, "last_failed_operation_type", failure.Type, "last_failed_operation_error", failure.ErrorMessage, "last_failed_operation_at", formatModeTime(failure.CompletedAt))
	}
	if app.Route != nil {
		pairs = append(pairs, "route_hostname", strings.TrimSpace(app.Route.Hostname), "route_path_prefix", model.NormalizeAppRoutePathPrefix(app.Route.PathPrefix), "route_base_domain", strings.TrimSpace(app.Route.BaseDomain), "route_public_url", strings.TrimSpace(app.Route.PublicURL), "route_domain_name", strings.TrimSpace(app.Route.DomainName), "route_entrypoint_name", strings.TrimSpace(app.Route.EntrypointName))
	}
	if app.Source != nil {
		pairs = append(pairs, "repo_branch", strings.TrimSpace(app.Source.RepoBranch), "commit_sha", strings.TrimSpace(app.Source.CommitSHA), "commit_committed_at", strings.TrimSpace(app.Source.CommitCommittedAt), "image_ref", strings.TrimSpace(app.Source.ImageRef), "resolved_image_ref", strings.TrimSpace(app.Source.ResolvedImageRef), "build_strategy", strings.TrimSpace(app.Source.BuildStrategy), "source_dir", strings.TrimSpace(app.Source.SourceDir), "dockerfile_path", strings.TrimSpace(app.Source.DockerfilePath), "build_context_dir", strings.TrimSpace(app.Source.BuildContextDir), "compose_service", strings.TrimSpace(app.Source.ComposeService), "detected_provider", strings.TrimSpace(app.Source.DetectedProvider), "detected_stack", strings.TrimSpace(app.Source.DetectedStack))
	}
	return writeKVs(w, pairs...)
}

// Use the same ownership and binding resolution as app db show.
func appPostgresRuntimeID(app model.App) string {
	if pg := ownedManagedPostgresSpec(app); pg != nil {
		return strings.TrimSpace(pg.RuntimeID)
	}
	return ""
}

func sourceRef(source *model.AppSource) string {
	if source == nil {
		return ""
	}
	switch {
	case strings.TrimSpace(source.RepoURL) != "":
		return source.RepoURL
	case strings.TrimSpace(source.ImageRef) != "":
		return source.ImageRef
	case strings.TrimSpace(source.ResolvedImageRef) != "":
		return source.ResolvedImageRef
	default:
		return ""
	}
}

func formatTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

func formatModeTime(t *time.Time) string {
	if t == nil {
		return ""
	}
	return formatTime(*t)
}

func formatFileMode(mode int32) string {
	if mode <= 0 {
		return ""
	}
	return strconv.FormatInt(int64(mode), 8)
}

func maxInt(left, right int) int {
	if left > right {
		return left
	}
	return right
}
