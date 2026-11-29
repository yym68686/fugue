package controller

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"fugue/internal/model"
	"fugue/internal/runtime"
)

func workspaceApplicationPeer(tenantID string) map[string]any {
	return map[string]any{"podSelector": map[string]any{
		"matchLabels": map[string]string{
			runtime.FugueLabelTenantID:  tenantID,
			runtime.FugueLabelManagedBy: runtime.FugueLabelManagedByValue,
		},
		"matchExpressions": []map[string]string{{"key": runtime.FugueLabelAppID, "operator": "Exists"}},
	}}
}

func (s *Service) reconcileWorkspaceAppIngress(ctx context.Context, client *kubeClient, namespace string, managed runtime.ManagedAppObject, app model.App) error {
	controlNamespace := strings.TrimSpace(s.Config.ControlPlaneNamespace)
	if controlNamespace == "" {
		return nil
	}
	owner := runtime.ManagedAppOwnerReference(managed)
	if app.ID == "" || app.TenantID == "" || namespace != runtime.NamespaceForTenant(app.TenantID) || namespace == controlNamespace ||
		owner == nil || managed.Metadata.Namespace != namespace || managed.Spec.AppID != app.ID || managed.Spec.TenantID != app.TenantID {
		return fmt.Errorf("invalid workspace application ingress identity for %s/%s", namespace, managed.Metadata.Name)
	}

	name := managed.Metadata.Name + "-workspace-ingress"
	collection := "/apis/networking.k8s.io/v1/namespaces/" + url.PathEscape(namespace) + "/networkpolicies"
	path := collection + "/" + url.PathEscape(name)
	current, found, err := client.getRawObject(ctx, path)
	if err != nil {
		return err
	}
	metadata := objectMapField(current, "metadata")
	if found && (!workspaceAppIngressOwned(current, owner, app) || objectStringField(metadata, "uid") == "" || objectStringField(metadata, "resourceVersion") == "") {
		return fmt.Errorf("workspace application ingress policy %s/%s has a foreign or incomplete owner", namespace, name)
	}
	policy := workspaceAppIngressPolicy(namespace, controlNamespace, name, owner, app)
	if !found {
		_, err = client.doJSON(ctx, http.MethodPost, collection, policy, nil)
		return err
	}
	if publicIngressPolicySpecEqual(current, policy) {
		return nil
	}
	patch := []map[string]any{
		{"op": "test", "path": "/metadata/uid", "value": metadata["uid"]},
		{"op": "test", "path": "/metadata/resourceVersion", "value": metadata["resourceVersion"]},
		{"op": "replace", "path": "/spec", "value": policy["spec"]},
	}
	_, err = client.doRequest(ctx, http.MethodPatch, path, "application/json-patch+json", patch, nil)
	return err
}

const workspaceIngressAppIDLabel = "network.fugue.dev/workspace-ingress-app-id"

func workspaceAppIngressOwned(policy map[string]any, owner *runtime.OwnerReference, app model.App) bool {
	labels := objectLabels(policy)
	if labels[workspaceIngressAppIDLabel] != app.ID || labels[runtime.FugueLabelTenantID] != app.TenantID {
		return false
	}
	owners, _ := objectMapField(policy, "metadata")["ownerReferences"].([]any)
	for _, raw := range owners {
		ref, _ := raw.(map[string]any)
		if ref["apiVersion"] == owner.APIVersion && ref["kind"] == owner.Kind && ref["name"] == owner.Name && ref["uid"] == owner.UID {
			return true
		}
	}
	return false
}

func workspaceAppIngressPolicy(namespace, controlNamespace, name string, owner *runtime.OwnerReference, app model.App) map[string]any {
	spec := map[string]any{
		"podSelector": map[string]any{"matchLabels": map[string]string{
			runtime.FugueLabelAppID:    app.ID,
			runtime.FugueLabelTenantID: app.TenantID,
		}},
		"policyTypes": []string{"Ingress"},
	}
	if policy := app.Spec.NetworkPolicy; policy == nil || policy.Ingress == nil || model.NormalizeAppNetworkPolicyMode(policy.Ingress.Mode) != model.AppNetworkPolicyModeRestricted {
		rules := []map[string]any{{"from": []map[string]any{
			{"namespaceSelector": map[string]any{"matchLabels": map[string]string{"kubernetes.io/metadata.name": controlNamespace}}},
		}}}
		var ports []map[string]any
		if model.AppHasClusterService(app.Spec) || model.AppSSHEnabled(app.Spec) {
			for _, port := range app.Spec.Ports {
				if port > 0 && port <= 65535 {
					ports = append(ports, map[string]any{"protocol": "TCP", "port": port})
				}
			}
		}
		if len(ports) != 0 {
			rules = append(rules, map[string]any{"from": []map[string]any{workspaceApplicationPeer(app.TenantID)}, "ports": ports})
		}
		spec["ingress"] = rules
	}
	return map[string]any{
		"apiVersion": runtime.KubernetesNetworkPolicyAPIVersion,
		"kind":       "NetworkPolicy",
		"metadata": map[string]any{
			"name":      name,
			"namespace": namespace,
			"labels": map[string]string{
				workspaceIngressAppIDLabel: app.ID,
				runtime.FugueLabelTenantID: app.TenantID,
			},
			"ownerReferences": []map[string]any{{
				"apiVersion": owner.APIVersion,
				"kind":       owner.Kind,
				"name":       owner.Name,
				"uid":        owner.UID,
			}},
		},
		"spec": spec,
	}
}
