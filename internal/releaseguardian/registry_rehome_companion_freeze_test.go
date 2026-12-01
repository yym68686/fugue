package releaseguardian

import (
	"context"
	"strings"
	"testing"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/testfixture/kubeadmission"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
)

func TestRegistryRehomeKubernetesCompanionFreezeAtProvider(t *testing.T) {
	cfg, identities := kubeadmission.Start(t, "fixture-legacy-writer", "fixture-new-writer")
	admin := admissionClient(t, cfg, "")
	old := admissionClient(t, identities["fixture-legacy-writer"], "")
	next := admissionClient(t, identities["fixture-new-writer"], "")
	ctx := t.Context()
	const protected, unprotected = "fixture-protected", "fixture-unprotected"
	const ns, other = "fixture-storage", "fixture-system"
	createAdmissionTestNamespace(t, ctx, admin, ns)
	createAdmissionTestNamespace(t, ctx, admin, other)
	meta := func(name string) metav1.ObjectMeta {
		return metav1.ObjectMeta{Name: name, Labels: map[string]string{"fixture": "companion-freeze"}}
	}
	rule := rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"pods"}, Verbs: []string{"get"}}
	for _, name := range []string{protected, unprotected} {
		if _, err := admin.RbacV1().ClusterRoles().Create(ctx, &rbacv1.ClusterRole{ObjectMeta: meta(name), Rules: []rbacv1.PolicyRule{rule}}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	for _, namespace := range []string{ns, other} {
		m := meta(protected)
		m.Namespace = namespace
		if _, err := admin.RbacV1().Roles(namespace).Create(ctx, &rbacv1.Role{ObjectMeta: m, Rules: []rbacv1.PolicyRule{rule}}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	ids := []declarativerelease.ResourceIdentity{
		{APIVersion: registryRehomeRBACVersion, Kind: "ClusterRole", Name: protected},
		{APIVersion: registryRehomeRBACVersion, Kind: "Role", Namespace: ns, Name: protected},
		{APIVersion: "v1", Kind: "ServiceAccount", Namespace: ns, Name: protected},
	}
	pairs := make([]KubeCutoverPolicy, 0, len(ids))
	for _, id := range ids {
		pair, err := registryRehomeCompanionPolicy(id)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := admin.AdmissionregistrationV1().ValidatingAdmissionPolicies().Create(ctx, pair.Policy, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := admin.AdmissionregistrationV1().ValidatingAdmissionPolicyBindings().Create(ctx, pair.Binding, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		pairs = append(pairs, pair)
	}
	deny := func(err error) bool {
		return apierrors.IsForbidden(err) && strings.Contains(err.Error(), "Fugue permissions freeze denies mutation")
	}
	dry := []string{metav1.DryRunAll}
	patch := []byte(`{"metadata":{"annotations":{"fixture":"probe"}}}`)
	patchCluster := func(ctx context.Context, name string) error {
		_, err := old.RbacV1().ClusterRoles().Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{DryRun: dry})
		return err
	}
	patchRole := func(ctx context.Context, namespace string) error {
		_, err := next.RbacV1().Roles(namespace).Patch(ctx, protected, types.MergePatchType, patch, metav1.PatchOptions{DryRun: dry})
		return err
	}
	createAccount := func(ctx context.Context, namespace string, explicit bool) error {
		m := meta(protected)
		m.Namespace = namespace
		if !explicit {
			m.Name, m.GenerateName = "", protected+"-"
		}
		_, err := next.CoreV1().ServiceAccounts(namespace).Create(ctx, &corev1.ServiceAccount{ObjectMeta: m}, metav1.CreateOptions{DryRun: dry})
		return err
	}
	if err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 15*time.Second, true, func(ctx context.Context) (bool, error) {
		return deny(patchCluster(ctx, protected)) && deny(patchRole(ctx, ns)) && deny(createAccount(ctx, ns, true)), nil
	}); err != nil {
		t.Fatalf("API server did not enforce the exact companion fences: %v", err)
	}
	if err := VerifyKubeCutoverPolicyPairs(ctx, admin, pairs); err != nil {
		t.Fatal(err)
	}
	if err := next.RbacV1().ClusterRoles().Delete(ctx, protected, metav1.DeleteOptions{DryRun: dry}); !deny(err) {
		t.Fatalf("delete allowed on a frozen ClusterRole: %v", err)
	}
	if err := old.RbacV1().Roles(ns).DeleteCollection(ctx, metav1.DeleteOptions{DryRun: dry}, metav1.ListOptions{LabelSelector: "fixture=companion-freeze"}); !deny(err) {
		t.Fatalf("collection delete allowed on a frozen Role: %v", err)
	}
	if err := patchCluster(ctx, unprotected); err != nil {
		t.Fatalf("protected name spilled over onto a different ClusterRole: %v", err)
	}
	if err := patchRole(ctx, other); err != nil {
		t.Fatalf("same role name in another namespace was blocked: %v", err)
	}
	if err := createAccount(ctx, other, true); err != nil {
		t.Fatalf("same ServiceAccount name in another namespace was blocked: %v", err)
	}
	if err := createAccount(ctx, ns, false); err != nil {
		t.Fatalf("unrelated generated ServiceAccount was blocked: %v", err)
	}
}
