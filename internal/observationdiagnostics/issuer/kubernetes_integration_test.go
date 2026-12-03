package issuer

import (
	"context"
	"crypto/x509"
	"errors"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fugue/internal/observationdiagnostics"
	appsv1 "k8s.io/api/apps/v1"
	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// This rehearsal may write fixtures only to a fresh, local kind cluster.
// Never fall back to the user's kubeconfig or current context.
func diagnosticKindClient(t *testing.T) (*kubernetes.Clientset, *rest.Config) {
	t.Helper()
	path := os.Getenv("FUGUE_TEST_DIAGNOSTIC_KIND_KUBECONFIG")
	if path == "" {
		t.Skip("set FUGUE_TEST_DIAGNOSTIC_KIND_KUBECONFIG for the disposable kind rehearsal")
	}
	if !filepath.IsAbs(path) {
		t.Fatal("explicit absolute kubeconfig path required")
	}
	raw, err := clientcmd.LoadFromFile(path)
	mustRehearse(t, "load kind kubeconfig", err)
	name := raw.CurrentContext
	selected := raw.Contexts[name]
	if !strings.HasPrefix(name, "kind-fugue-diagnostic-") || selected == nil ||
		selected.Cluster != name || len(raw.Clusters) != 1 || len(raw.Contexts) != 1 {
		t.Fatal("expected a single disposable kind-fugue-diagnostic-* context")
	}
	cluster := raw.Clusters[name]
	if cluster == nil || cluster.ProxyURL != "" || cluster.InsecureSkipTLSVerify || len(cluster.CertificateAuthorityData) == 0 {
		t.Fatal("expected an embedded kind API trust root without a proxy")
	}
	target, err := url.Parse(cluster.Server)
	mustRehearse(t, "parse kind API URL", err)
	ip, err := netip.ParseAddr(target.Hostname())
	if err != nil || !ip.IsLoopback() || target.Scheme != "https" || target.Port() == "" ||
		target.User != nil || target.Path != "" || target.RawQuery != "" || target.Fragment != "" {
		t.Fatal("kind API server must be a literal HTTPS loopback endpoint")
	}
	cfg, err := clientcmd.NewDefaultClientConfig(*raw, &clientcmd.ConfigOverrides{}).ClientConfig()
	mustRehearse(t, "open kind kubeconfig", err)
	cfg.Proxy = func(*http.Request) (*url.URL, error) { return nil, nil }
	cfg.Timeout = 5 * time.Second
	admin, err := kubernetes.NewForConfig(cfg)
	mustRehearse(t, "open kind admin client", err)
	nodes, err := admin.CoreV1().Nodes().List(t.Context(), metav1.ListOptions{})
	mustRehearse(t, "inspect the local kind node", err)
	if len(nodes.Items) != 1 || nodes.Items[0].Name != strings.TrimPrefix(name, "kind-")+"-control-plane" {
		t.Fatal("expected the disposable single-node kind control plane")
	}
	return admin, cfg
}

func mustRehearse(t *testing.T, action string, err error) {
	t.Helper()
	if err != nil {
		// Never print token request errors or connection config.
		t.Fatalf("%s failed (%T)", action, err)
	}
}

func TestRealKubernetesPodBoundEnrollment(t *testing.T) {
	admin, cfg := diagnosticKindClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	defer cancel()
	create := metav1.CreateOptions{}
	ns, err := admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "diagnostic-proof-"},
	}, create)
	mustRehearse(t, "create test namespace", err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = admin.RbacV1().ClusterRoleBindings().Delete(ctx, ns.Name, metav1.DeleteOptions{})
		_ = admin.RbacV1().ClusterRoles().Delete(ctx, ns.Name, metav1.DeleteOptions{})
		_ = admin.CoreV1().Namespaces().Delete(ctx, ns.Name, metav1.DeleteOptions{})
	})

	account := func(name string) *corev1.ServiceAccount {
		t.Helper()
		sa, err := admin.CoreV1().ServiceAccounts(ns.Name).Create(ctx, &corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{Name: name},
		}, create)
		mustRehearse(t, "create test service account", err)
		return sa
	}
	reviewer, frontend := account("reviewer"), account("frontend")
	rbac := admin.RbacV1()
	group := rbacv1.GroupName
	subjects := []rbacv1.Subject{{Kind: "ServiceAccount", Namespace: ns.Name, Name: reviewer.Name}}
	_, err = rbac.ClusterRoles().Create(ctx, &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: ns.Name},
		Rules:      []rbacv1.PolicyRule{{Verbs: []string{"create"}, APIGroups: []string{"authentication.k8s.io"}, Resources: []string{"tokenreviews"}}},
	}, create)
	mustRehearse(t, "create TokenReview-only cluster role", err)
	_, err = rbac.ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: ns.Name}, Subjects: subjects,
		RoleRef: rbacv1.RoleRef{APIGroup: group, Kind: "ClusterRole", Name: ns.Name},
	}, create)
	mustRehearse(t, "bind TokenReview-only cluster role", err)
	_, err = rbac.Roles(ns.Name).Create(ctx, &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: "workload-identity"},
		Rules: []rbacv1.PolicyRule{
			{Verbs: []string{"get"}, APIGroups: []string{""}, Resources: []string{"pods"}},
			{Verbs: []string{"get"}, APIGroups: []string{"apps"}, Resources: []string{"replicasets"}},
		},
	}, create)
	mustRehearse(t, "create read-only namespaced role", err)
	_, err = rbac.RoleBindings(ns.Name).Create(ctx, &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "workload-identity"}, Subjects: subjects,
		RoleRef: rbacv1.RoleRef{APIGroup: group, Kind: "Role", Name: "workload-identity"},
	}, create)
	mustRehearse(t, "bind read-only namespaced role", err)

	mint := func(sa string, audience []string, bound *authv1.BoundObjectReference) string {
		t.Helper()
		issued, err := admin.CoreV1().ServiceAccounts(ns.Name).CreateToken(ctx, sa, &authv1.TokenRequest{
			Spec: authv1.TokenRequestSpec{Audiences: audience, BoundObjectRef: bound},
		}, create)
		mustRehearse(t, "create disposable token", err)
		return issued.Status.Token
	}
	reviewCfg := rest.AnonymousClientConfig(cfg)
	reviewCfg.BearerToken = mint(reviewer.Name, nil, nil)
	reviewerClient, err := kubernetes.NewForConfig(reviewCfg)
	mustRehearse(t, "open scoped reviewer client", err)
	_, err = reviewerClient.CoreV1().Secrets(ns.Name).Get(ctx, "not-a-secret", metav1.GetOptions{})
	if !apierrors.IsForbidden(err) {
		t.Fatal("reviewer must not be authorized to read Secrets")
	}
	kube, err := newKubeCluster(reviewCfg)
	mustRehearse(t, "open issuer Kubernetes client", err)

	// Scheduling and actual Deployment/ReplicaSet ownership matter; workload
	// code does not run, and this fixture does not depend on a registry.
	labels := map[string]string{"app": "diagnostic-fixture"}
	image := "registry.invalid/proof@sha256:" + strings.Repeat("a", 64)
	no := false
	template := corev1.PodSpec{ServiceAccountName: frontend.Name, AutomountServiceAccountToken: &no,
		Containers: []corev1.Container{{Name: "front", Image: image, ImagePullPolicy: corev1.PullNever}}}
	deploy, err := admin.AppsV1().Deployments(ns.Name).Create(ctx, &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "fixture"},
		Spec: appsv1.DeploymentSpec{Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: template}},
	}, create)
	mustRehearse(t, "create fixture Deployment", err)
	pods := admin.CoreV1().Pods(ns.Name)
	var pod corev1.Pod
	err = wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		found, err := pods.List(ctx, metav1.ListOptions{LabelSelector: "app=diagnostic-fixture"})
		if err != nil || len(found.Items) != 1 || found.Items[0].Spec.NodeName == "" {
			return false, err
		}
		pod = found.Items[0]
		return true, nil
	})
	mustRehearse(t, "wait for the Deployment Pod and scheduler", err)

	ownedToken := func(pod corev1.Pod, audience ...string) string {
		return mint(frontend.Name, audience, &authv1.BoundObjectReference{
			APIVersion: "v1", Kind: "Pod", Name: pod.Name, UID: pod.UID,
		})
	}
	ca, key := testCA(t, time.Now())
	binding := Binding{
		Namespace: ns.Name, ServiceAccount: frontend.Name, ServiceAccountUID: string(frontend.UID),
		Kind: "Deployment", Name: deploy.Name, UID: string(deploy.UID),
		Container: "front", Image: image, Role: observationdiagnostics.Front,
	}
	signer, err := New(kube, ca, key, []Binding{binding})
	mustRehearse(t, "configure fixture signer", err)
	csr := csrFor(t, newKey(t), &x509.CertificateRequest{})
	bound := ownedToken(pod, Audience)
	der, err := signer.Issue(ctx, bound, csr)
	mustRehearse(t, "issue credential using a genuine Pod-bound TokenReview", err)
	leaf, err := x509.ParseCertificate(der)
	mustRehearse(t, "parse signed fixture leaf", err)
	name, err := observationdiagnostics.ServerName(ns.Name, string(pod.UID), observationdiagnostics.Front)
	mustRehearse(t, "construct expected Pod-scoped name", err)
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	_, err = leaf.Verify(x509.VerifyOptions{Roots: roots, DNSName: name, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}})
	mustRehearse(t, "verify signed Pod-scoped server leaf", err)
	if len(leaf.DNSNames) != 1 || len(leaf.ExtKeyUsage) != 1 {
		t.Fatal("the fixture leaf was authorized for more than one identity or use")
	}

	template.NodeName = pod.Spec.NodeName
	unowned, err := pods.Create(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "unowned"}, Spec: template}, create)
	mustRehearse(t, "create fixture with the same account and image but without a Deployment owner", err)
	for _, bad := range []string{
		mint(frontend.Name, []string{Audience}, nil),
		ownedToken(pod, "another-purpose"),
		ownedToken(pod, Audience, "another-purpose"),
		ownedToken(*unowned, Audience),
	} {
		if out, err := signer.Issue(ctx, bad, csr); len(out) != 0 || !errors.Is(err, ErrDenied) {
			t.Fatal("a token without the exact audience and workload binding was not denied")
		}
	}
	replaced := binding
	replaced.UID = "replaced-workload"
	replacedImage := binding
	replacedImage.Image = "registry.invalid/proof@sha256:" + strings.Repeat("b", 64)
	for _, bad := range []Binding{replaced, replacedImage} {
		refusing, err := New(kube, ca, key, []Binding{bad})
		mustRehearse(t, "configure signer with a different rollout identity", err)
		if out, err := refusing.Issue(ctx, bound, csr); len(out) != 0 || !errors.Is(err, ErrDenied) {
			t.Fatal("an undeclared workload UID or image was not denied")
		}
	}
}
