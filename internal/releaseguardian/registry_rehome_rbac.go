package releaseguardian

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"fugue/internal/declarativerelease"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

const registryRehomeRBACVersion = "rbac.authorization.k8s.io/v1"

type RegistryRehomeObservedCompanion struct {
	Live            RegistryRehomeObservedObject `json:"live"`
	ResourceVersion string                       `json:"resourceVersion"`
	Declaration     RegistryRehomeCompanion      `json:"declaration"`
}

func (review RegistryRehomeReview) requireExecutableCompanions() error {
	if review.Draft.Schema == registryRehomeDraftV2 || len(review.Draft.RBAC) != 0 || len(review.Source.RBAC) != 0 {
		return errors.New("registry rehome with RBAC companions is shadow-only until their provider write boundary is enrolled")
	}
	return nil
}

func registryRehomeServiceIdentity(id declarativerelease.ResourceIdentity, namespace string) bool {
	return id.APIVersion == "v1" && id.Kind == "Service" && id.Namespace == namespace && componentPattern.MatchString(id.Name)
}

func registryRehomeRBACIdentity(id declarativerelease.ResourceIdentity) bool {
	if !componentPattern.MatchString(id.Name) {
		return false
	}
	switch id.Kind {
	case "ClusterRole", "ClusterRoleBinding":
		return id.APIVersion == registryRehomeRBACVersion && id.Namespace == ""
	case "Role", "RoleBinding":
		return id.APIVersion == registryRehomeRBACVersion && componentPattern.MatchString(id.Namespace)
	case "ServiceAccount":
		return id.APIVersion == "v1" && componentPattern.MatchString(id.Namespace)
	default:
		return false
	}
}

func registryRehomeRBACOrder(id declarativerelease.ResourceIdentity) string {
	return id.APIVersion + "\x00" + id.Kind + "\x00" + id.Namespace + "\x00" + id.Name
}

func registryRehomeRBACResource(id declarativerelease.ResourceIdentity) (group, resource string, ok bool) {
	if !registryRehomeRBACIdentity(id) {
		return "", "", false
	}
	switch id.Kind {
	case "ClusterRole":
		return rbacv1.GroupName, "clusterroles", true
	case "ClusterRoleBinding":
		return rbacv1.GroupName, "clusterrolebindings", true
	case "Role":
		return rbacv1.GroupName, "roles", true
	case "RoleBinding":
		return rbacv1.GroupName, "rolebindings", true
	case "ServiceAccount":
		return "", "serviceaccounts", true
	default:
		return "", "", false
	}
}

// The resource set's subset comparison alone is not sufficient for RBAC:
// an extra verb, rule, or subject can change the effective authorization.
// An aggregated role cannot be verified as static by these object reads.
func registryRehomeRBACAccess(id declarativerelease.ResourceIdentity, object map[string]any) ([]byte, error) {
	switch id.Kind {
	case "ClusterRole", "Role":
		rules, ok := object["rules"].([]any)
		if _, aggregated := object["aggregationRule"]; aggregated || !ok || len(rules) == 0 {
			return nil, errors.New("registry rehome requires explicit static RBAC rules")
		}
		return declarativerelease.CanonicalJSON(rules)
	case "ClusterRoleBinding", "RoleBinding":
		ref, refOK := object["roleRef"].(map[string]any)
		subjects, subjectsOK := object["subjects"].([]any)
		if !refOK || !subjectsOK || len(subjects) == 0 {
			return nil, errors.New("registry rehome requires explicit RBAC binding roleRef and subjects")
		}
		return declarativerelease.CanonicalJSON(map[string]any{"roleRef": ref, "subjects": subjects})
	case "ServiceAccount":
		access := make(map[string]any, 3)
		if value, present := object["automountServiceAccountToken"]; present {
			if _, ok := value.(bool); !ok {
				return nil, errors.New("registry rehome ServiceAccount has invalid token automount")
			}
			access["automountServiceAccountToken"] = value
		}
		for _, key := range []string{"imagePullSecrets", "secrets"} {
			if value, present := object[key]; present {
				list, ok := value.([]any)
				if !ok {
					return nil, errors.New("registry rehome ServiceAccount has invalid secret references")
				}
				if len(list) != 0 {
					access[key] = list
				}
			}
		}
		return declarativerelease.CanonicalJSON(access)
	default:
		return nil, errors.New("unsupported registry rehome RBAC companion")
	}
}

// readRegistryRehomeRBAC only gets the named sealed object. It is not an
// RBAC writer or proof that every authorization input in the cluster is held.
func readRegistryRehomeRBAC(ctx context.Context, client kubernetes.Interface, id declarativerelease.ResourceIdentity,
	wanted map[string]any, declaration RegistryRehomeCompanion) (RegistryRehomeObservedCompanion, error) {
	var none RegistryRehomeObservedCompanion
	if !registryRehomeRBACIdentity(id) {
		return none, errors.New("registry rehome RBAC companion is outside its approved scope")
	}
	rbac := client.RbacV1()
	var meta metav1.Object
	var value any
	var err error
	switch id.Kind {
	case "ClusterRole":
		obj, getErr := rbac.ClusterRoles().Get(ctx, id.Name, metav1.GetOptions{})
		meta, value, err = obj, obj, getErr
	case "ClusterRoleBinding":
		obj, getErr := rbac.ClusterRoleBindings().Get(ctx, id.Name, metav1.GetOptions{})
		meta, value, err = obj, obj, getErr
	case "Role":
		obj, getErr := rbac.Roles(id.Namespace).Get(ctx, id.Name, metav1.GetOptions{})
		meta, value, err = obj, obj, getErr
	case "RoleBinding":
		obj, getErr := rbac.RoleBindings(id.Namespace).Get(ctx, id.Name, metav1.GetOptions{})
		meta, value, err = obj, obj, getErr
	case "ServiceAccount":
		obj, getErr := client.CoreV1().ServiceAccounts(id.Namespace).Get(ctx, id.Name, metav1.GetOptions{})
		meta, value, err = obj, obj, getErr
	}
	if err != nil {
		return none, fmt.Errorf("read companion %s %s: %w", id.Kind, id.Name, err)
	}
	if meta.GetDeletionTimestamp() != nil || meta.GetName() != id.Name || meta.GetNamespace() != id.Namespace || meta.GetUID() == "" ||
		meta.GetResourceVersion() == "" || meta.GetGeneration() < 0 {
		return none, errors.New("registry rehome RBAC companion has no stable provider identity")
	}
	observed, err := rehomeJSONMap(value)
	if err != nil {
		return none, err
	}
	observed["apiVersion"], observed["kind"] = id.APIVersion, id.Kind
	access, err := registryRehomeRBACAccess(id, observed)
	if err != nil {
		return none, err
	}
	sealedAccess, err := registryRehomeRBACAccess(id, wanted)
	if err != nil || !bytes.Equal(sealedAccess, access) {
		return none, errors.New("companion RBAC access differs from its sealed declaration")
	}
	if mismatch := declarativerelease.ResourceDesiredMismatch(wanted, observed); mismatch != "" {
		return none, fmt.Errorf("companion RBAC differs from its sealed declaration at %s", mismatch)
	}
	// Count changes to access even if this API does not advance generation.
	return RegistryRehomeObservedCompanion{
		Live:            RegistryRehomeObservedObject{id, string(meta.GetUID()), meta.GetGeneration(), digest(access)},
		ResourceVersion: meta.GetResourceVersion(), Declaration: declaration,
	}, nil
}
