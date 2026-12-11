package cli

import (
	"fmt"
	"fugue/internal/model"
	"io"
	"strings"
)

type appRouteShowResult struct {
	AppID             string                        `json:"app_id"`
	Route             *model.AppRoute               `json:"route,omitempty"`
	Namespace         string                        `json:"namespace,omitempty"`
	Deployment        string                        `json:"deployment,omitempty"`
	ExpectedRevision  string                        `json:"expected_revision,omitempty"`
	ReadyPods         []string                      `json:"ready_pods,omitempty"`
	ServingPods       []string                      `json:"serving_pods,omitempty"`
	ServingRevisions  []string                      `json:"serving_revisions,omitempty"`
	Service           *model.ClusterServiceDetail   `json:"service,omitempty"`
	Rollout           *model.ClusterRolloutStatus   `json:"rollout,omitempty"`
	PodInventory      *model.AppRuntimePodInventory `json:"pod_inventory,omitempty"`
	EndpointsSwitched bool                          `json:"endpoints_switched"`
	ConclusionCode    string                        `json:"conclusion_code,omitempty"`
	Conclusion        string                        `json:"conclusion,omitempty"`
	Warnings          []string                      `json:"warnings,omitempty"`
	Delivery          *routeDelivery                `json:"public_delivery,omitempty"`
}

func (c *CLI) loadAppRouteShowResult(client *Client, app model.App) appRouteShowResult {
	result := appRouteShowResult{
		AppID:    strings.TrimSpace(app.ID),
		Route:    app.Route,
		Warnings: []string{},
	}
	inventory, err := client.GetAppRuntimePods(app.ID, "app")
	if err != nil {
		result.Warnings = append(result.Warnings, fmt.Sprintf("runtime pod inventory unavailable: %v", err))
		finalizeAppRouteShowResult(&result)
		return result
	}
	result.PodInventory = &inventory
	result.Namespace = strings.TrimSpace(inventory.Namespace)
	result.Deployment = deploymentNameFromInventory(inventory)
	result.ExpectedRevision = latestRuntimeRevision(inventory.Groups)
	result.ReadyPods = readyPodNames(inventory)
	servingPods, service, err := c.loadServingPodsForVerification(client, app, inventory)
	if err != nil {
		result.Warnings = append(result.Warnings, fmt.Sprintf("service endpoints unavailable: %v", err))
	} else {
		result.Service = service
		result.ServingPods = servingPods
		result.ServingRevisions = endpointPodRevisions(*service, inventory)
		if result.ExpectedRevision != "" && len(result.ServingRevisions) > 0 && allStringsEqual(result.ServingRevisions, result.ExpectedRevision) {
			result.EndpointsSwitched = true
		}
	}
	if result.Namespace != "" && result.Deployment != "" {
		rollout, err := client.GetClusterRolloutStatus(result.Namespace, "deployment", result.Deployment)
		if err != nil {
			result.Warnings = append(result.Warnings, fmt.Sprintf("rollout status unavailable: %v", err))
		} else {
			result.Rollout = &rollout
		}
	}
	finalizeAppRouteShowResult(&result)
	return result
}

func finalizeAppRouteShowResult(result *appRouteShowResult) {
	if result == nil {
		return
	}
	switch {
	case result.Service == nil || result.PodInventory == nil:
		result.ConclusionCode = "inconclusive"
		result.Conclusion = "the CLI could not confirm which endpoints the internal Service currently reaches"
	case result.Rollout != nil && strings.EqualFold(strings.TrimSpace(result.Rollout.Status), "ready") && !result.EndpointsSwitched:
		result.ConclusionCode = "endpoints_not_switched"
		result.Conclusion = "the deployment rollout is ready, but the service endpoints have not fully switched to the serving revision"
	case result.EndpointsSwitched:
		result.ConclusionCode = "in_sync"
		result.Conclusion = "internal Service endpoints have switched to the expected revision; public delivery is not verified (use --public)"
	case len(result.ServingPods) == 0:
		result.ConclusionCode = "no_endpoints"
		result.Conclusion = "the app service currently has no ready endpoints"
	default:
		result.ConclusionCode = "rolling"
		result.Conclusion = "the service endpoints are still converging on the latest ready revision"
	}
}

func renderAppRouteShowResult(w io.Writer, result appRouteShowResult) error {
	return writeOut(w, func(out *errWriter) {
		pairs := []string{"app_id", result.AppID}
		if result.Route != nil {
			pairs = append(pairs, "hostname", result.Route.Hostname, "path_prefix", model.NormalizeAppRoutePathPrefix(result.Route.PathPrefix), "base_domain", result.Route.BaseDomain, "public_url", result.Route.PublicURL, "domain_name", result.Route.DomainName, "entrypoint_name", result.Route.EntrypointName)
			appendIf(&pairs, result.Route.ServicePort > 0, "service_port", fmt.Sprintf("%d", result.Route.ServicePort))
		}
		pairs = append(pairs, "namespace", result.Namespace, "deployment", result.Deployment, "expected_revision", result.ExpectedRevision, "serving_revisions", strings.Join(result.ServingRevisions, ","), "endpoints_switched", fmt.Sprintf("%t", result.EndpointsSwitched), "conclusion_code", result.ConclusionCode, "conclusion", result.Conclusion)
		out.Do(writeKVs(out, pairs...))
		if d := result.Delivery; d != nil {
			out.Do(writeKVs(out, "delivery_observed_at", d.At, "workload", d.Workload, "target_stable", d.Stable, "route_publication", d.Publication, "edge_apply", d.Edge, "public_http", fmt.Sprint(d.HTTP), "public_edge_request", d.RequestID, "delivery_reason", d.Reason))
		}
		if len(result.ReadyPods) > 0 {
			out.Printf("ready_pods=%s\n", strings.Join(result.ReadyPods, ","))
		}
		if len(result.ServingPods) > 0 {
			out.Printf("serving_pods=%s\n", strings.Join(result.ServingPods, ","))
		}
		if result.Rollout != nil {
			out.Println()
			out.Do(writeKVs(out, "rollout_status", result.Rollout.Status, "rollout_message", result.Rollout.Message, "desired_replicas", formatOptionalInt32(result.Rollout.DesiredReplicas), "ready_replicas", formatOptionalInt32(result.Rollout.ReadyReplicas), "updated_replicas", formatOptionalInt32(result.Rollout.UpdatedReplicas), "available_replicas", formatOptionalInt32(result.Rollout.AvailableReplicas)))
		}
		if result.Service != nil {
			out.Println()
			out.Do(writeKVs(out, "service_name", result.Service.Name, "service_type", result.Service.Type, "service_cluster_ip", result.Service.ClusterIP))
			out.Do(writeAppRouteEndpointTable(out, result.Service.Endpoints))
		}
		if result.PodInventory != nil {
			out.Println()
			out.Println("pods")
			out.Do(renderAppRuntimePodInventory(out, *result.PodInventory))
		}
		for _, warning := range result.Warnings {
			out.Printf("warning=%s\n", warning)
		}
	})
}

func writeAppRouteEndpointTable(w io.Writer, endpoints []model.ClusterServiceEndpoint) error {
	if len(endpoints) == 0 {
		return nil
	}
	if _, err := fmt.Fprintln(w, "service_endpoints"); err != nil {
		return err
	}
	return writeTabTable(w,
		"POD\tREADY\tIP\tNODE\tTARGET", func(tw *errWriter) {
			for _, endpoint := range endpoints {
				target := firstNonEmptyTrimmed(endpoint.TargetName, endpoint.TargetKind)
				tw.Printf("%s\t%t\t%s\t%s\t%s\n", endpoint.Pod, endpoint.Ready, endpoint.IP, endpoint.NodeName, target)
			}
		})
}
