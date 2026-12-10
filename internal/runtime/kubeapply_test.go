package runtime

import "testing"
import "fugue/internal/testkit"

func TestObjectAPIPathSupportsNetworkPolicy(t *testing.T) {
	path := testkit.Must(ObjectAPIPath("tenant-demo", map[string]any{"apiVersion": KubernetesNetworkPolicyAPIVersion, "kind": "NetworkPolicy", "metadata": map[string]any{"name": "app-demo-net"}}))(t)
	want := "/apis/networking.k8s.io/v1/namespaces/tenant-demo/networkpolicies/app-demo-net"
	testkit.Requiref(t, path == want, "unexpected network policy API path %q, want %q", path, want)
}

func TestObjectAPIPathSupportsRoleAndRoleBinding(t *testing.T) {
	rolePath := testkit.Must(ObjectAPIPath("tenant-demo", map[string]any{"apiVersion": KubernetesRBACAPIVersion, "kind": "Role", "metadata": map[string]any{"name": "fugue-drain-agent-event-recorder"}}))(t)
	testkit.Equal(t, "/apis/rbac.authorization.k8s.io/v1/namespaces/tenant-demo/roles/fugue-drain-agent-event-recorder", rolePath)
	roleBindingPath := testkit.Must(ObjectAPIPath("tenant-demo", map[string]any{"apiVersion": KubernetesRBACAPIVersion, "kind": "RoleBinding", "metadata": map[string]any{"name": "fugue-drain-agent-event-recorder"}}))(t)
	testkit.Equal(t, "/apis/rbac.authorization.k8s.io/v1/namespaces/tenant-demo/rolebindings/fugue-drain-agent-event-recorder", roleBindingPath)
}
