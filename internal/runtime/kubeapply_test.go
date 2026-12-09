package runtime

import "testing"
import "fugue/internal/testkit"

func TestObjectAPIPathSupportsNetworkPolicy(t *testing.T) {
	path, err := ObjectAPIPath("tenant-demo", map[string]any{
		"apiVersion": KubernetesNetworkPolicyAPIVersion,
		"kind":       "NetworkPolicy",
		"metadata": map[string]any{
			"name": "app-demo-net",
		},
	})
	mustNoErr(t, err)

	want := "/apis/networking.k8s.io/v1/namespaces/tenant-demo/networkpolicies/app-demo-net"
	testkit.Requiref(t, path == want, "unexpected network policy API path %q, want %q", path, want)
}

func TestObjectAPIPathSupportsRoleAndRoleBinding(t *testing.T) {
	rolePath, err := ObjectAPIPath("tenant-demo", map[string]any{
		"apiVersion": KubernetesRBACAPIVersion,
		"kind":       "Role",
		"metadata": map[string]any{
			"name": "fugue-drain-agent-event-recorder",
		},
	})
	mustNoErr(t, err)
	if want := "/apis/rbac.authorization.k8s.io/v1/namespaces/tenant-demo/roles/fugue-drain-agent-event-recorder"; rolePath != want {
		t.Fatalf("unexpected role API path %q, want %q", rolePath, want)
	}

	roleBindingPath, err := ObjectAPIPath("tenant-demo", map[string]any{
		"apiVersion": KubernetesRBACAPIVersion,
		"kind":       "RoleBinding",
		"metadata": map[string]any{
			"name": "fugue-drain-agent-event-recorder",
		},
	})
	mustNoErr(t, err)
	if want := "/apis/rbac.authorization.k8s.io/v1/namespaces/tenant-demo/rolebindings/fugue-drain-agent-event-recorder"; roleBindingPath != want {
		t.Fatalf("unexpected rolebinding API path %q, want %q", roleBindingPath, want)
	}
}
