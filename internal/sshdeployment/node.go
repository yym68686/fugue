package sshdeployment

import (
	"regexp"

	"fugue/internal/managedssh"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var localSlotName = regexp.MustCompile(`^ssh-[a-f0-9]{32}$`)

func AgentName(slot string) string         { return slot + "-agent" }
func GatewaySecretName(slot string) string { return slot + "-gateway-tls" }
func NodeSecretName(slot string) string    { return slot + "-agent-tls" }

func socketVolume(slot, directoryType string) map[string]any {
	return map[string]any{"name": "node-transport", "hostPath": map[string]any{
		"path": "/var/lib/fugue/managed-ssh/" + slot, "type": directoryType,
	}}
}

func exactNodeAffinity(node string) map[string]any {
	return map[string]any{"nodeAffinity": map[string]any{
		"requiredDuringSchedulingIgnoredDuringExecution": map[string]any{"nodeSelectorTerms": []any{
			map[string]any{"matchFields": []any{map[string]any{"key": "metadata.name", "operator": "In", "values": []string{node}}}},
		}},
	}}
}

// NodeExecutorObjects is deliberately separate from the edge-facing gateway.
// Only this process sees the host runtime socket, and it exposes no IP listener.
func NodeExecutorObjects(plan DeploymentPlan) ([]any, error) {
	if err := validateDeploymentPlan(plan); err != nil || plan.NodeAddress != managedssh.LocalNodeAddress {
		return nil, managedssh.ErrConfiguration
	}
	name := AgentName(plan.Name)
	meta := metav1.ObjectMeta{Name: name, Namespace: plan.Namespace}
	roleMeta := metav1.ObjectMeta{Name: name, Namespace: plan.Target.Namespace}
	account := corev1.ServiceAccount{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceAccount"}, ObjectMeta: meta}
	role := rbacv1.Role{TypeMeta: metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "Role"}, ObjectMeta: roleMeta, Rules: []rbacv1.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"pods"}, ResourceNames: []string{plan.Target.PodName}, Verbs: []string{"get"}},
	}}
	binding := rbacv1.RoleBinding{TypeMeta: metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "RoleBinding"}, ObjectMeta: roleMeta,
		Subjects: []rbacv1.Subject{{Kind: "ServiceAccount", Name: name, Namespace: plan.Namespace}},
		RoleRef:  rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "Role", Name: name},
	}
	labels := map[string]string{"fugue.pro/ssh-agent-slot": plan.Name, "app.kubernetes.io/component": "managed-ssh-node"}
	deployment := map[string]any{
		"apiVersion": "apps/v1", "kind": "Deployment", "metadata": meta,
		"spec": map[string]any{
			"replicas": 1, "selector": map[string]any{"matchLabels": map[string]string{"fugue.pro/ssh-agent-slot": plan.Name}},
			"strategy": map[string]any{"type": "Recreate"},
			"template": map[string]any{"metadata": map[string]any{"labels": labels}, "spec": map[string]any{
				"serviceAccountName": name, "hostNetwork": true, "enableServiceLinks": false,
				"affinity": exactNodeAffinity(plan.NodeName), "nodeSelector": map[string]string{"kubernetes.io/arch": plan.Architecture},
				"securityContext": map[string]any{"seccompProfile": map[string]any{"type": "RuntimeDefault"}},
				"containers": []any{map[string]any{
					"name": "executor", "image": plan.Image, "imagePullPolicy": "IfNotPresent",
					"command": []string{"/usr/local/bin/fugue-ssh-node"},
					"args": []string{
						"--listen=" + managedssh.LocalNodeAddress, "--policy=/run/fugue/node-identity/policy.json",
						"--ca=/run/fugue/node-identity/ca.pem", "--cert=/run/fugue/node-identity/tls.crt", "--key=/run/fugue/node-identity/tls.key",
						"--node-name=" + plan.NodeName, "--containerd-socket=/run/fugue/cri.sock", "--helper-digest=" + plan.HelperDigest,
					},
					"securityContext": map[string]any{"runAsUser": 0, "allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "capabilities": map[string]any{"drop": []string{"ALL"}}},
					"resources":       map[string]any{"requests": map[string]string{"cpu": "10m", "memory": "32Mi"}, "limits": map[string]string{"cpu": "500m", "memory": "128Mi"}},
					"volumeMounts": []any{
						map[string]any{"name": "node-transport", "mountPath": "/run/fugue/node-transport"},
						map[string]any{"name": "local-cri", "mountPath": "/run/fugue/cri.sock", "readOnly": true},
						map[string]any{"name": "identity", "mountPath": "/run/fugue/node-identity", "readOnly": true},
					},
				}},
				"volumes": []any{
					socketVolume(plan.Name, "DirectoryOrCreate"),
					map[string]any{"name": "local-cri", "hostPath": map[string]any{"path": "/run/k3s/containerd/containerd.sock", "type": "Socket"}},
					map[string]any{"name": "identity", "secret": map[string]any{"secretName": NodeSecretName(plan.Name), "defaultMode": 0o400}},
				},
			}},
		},
	}
	return []any{account, role, binding, deployment}, nil
}
