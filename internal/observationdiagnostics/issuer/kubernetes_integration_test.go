package issuer

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fugue/internal/frontnetwork"
	"fugue/internal/observationdiagnostics"
	"fugue/internal/testkit"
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
	testkit.Require(t, filepath.IsAbs(path), "explicit absolute kubeconfig path required")
	raw, err := clientcmd.LoadFromFile(path)
	mustRehearse(t, "load kind kubeconfig", err)
	name := raw.CurrentContext
	selected := raw.Contexts[name]
	testkit.Require(t, !(!strings.HasPrefix(name, "kind-fugue-diagnostic-") || selected == nil ||
		selected.Cluster != name || len(raw.Clusters) != 1 || len(raw.Contexts) != 1), "expected a single disposable kind-fugue-diagnostic-* context")
	cluster := raw.Clusters[name]
	testkit.Require(t, !(cluster == nil || cluster.ProxyURL != "" || cluster.InsecureSkipTLSVerify || len(cluster.CertificateAuthorityData) == 0), "expected an embedded kind API trust root without a proxy")
	target, err := url.Parse(cluster.Server)
	mustRehearse(t, "parse kind API URL", err)
	ip, err := netip.ParseAddr(target.Hostname())
	testkit.Require(t, !(err != nil || !ip.IsLoopback() || target.Scheme != "https" || target.Port() == "" ||
		target.User != nil || target.Path != "" || target.RawQuery != "" || target.Fragment != ""), "kind API server must be a literal HTTPS loopback endpoint")
	cfg, err := clientcmd.NewDefaultClientConfig(*raw, &clientcmd.ConfigOverrides{}).ClientConfig()
	mustRehearse(t, "open kind kubeconfig", err)
	cfg.Proxy = func(*http.Request) (*url.URL, error) { return nil, nil }
	cfg.Timeout = 5 * time.Second
	admin, err := kubernetes.NewForConfig(cfg)
	mustRehearse(t, "open kind admin client", err)
	nodes, err := admin.CoreV1().Nodes().List(t.Context(), metav1.ListOptions{})
	mustRehearse(t, "inspect the local kind node", err)
	testkit.Require(t, !(len(nodes.Items) != 1 || nodes.Items[0].Name != strings.TrimPrefix(name, "kind-")+"-control-plane"), "expected the disposable single-node kind control plane")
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
	reviewer, frontend, worker := account("reviewer"), account("frontend"), account("observer")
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
	testkit.Require(t, apierrors.IsForbidden(err), "reviewer must not be authorized to read Secrets")
	kube, err := newKubeCluster(reviewCfg)
	mustRehearse(t, "open issuer Kubernetes client", err)

	// The pinned Kind node already contains this multi-platform pause image.
	// The rehearsal setup exposes its exact repo digest locally, without an
	// external registry. The application container itself must be running.
	labels := map[string]string{"app": "diagnostic-fixture"}
	image := "registry.k8s.io/pause@sha256:ee6521f290b2168b6e0935a181d4cff9be1ac3f505666ef0e3c98fae8199917a"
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
	running := func(selector, container string) corev1.Pod {
		t.Helper()
		var pod corev1.Pod
		err := wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
			found, err := pods.List(ctx, metav1.ListOptions{LabelSelector: selector})
			if err != nil || len(found.Items) != 1 || found.Items[0].Spec.NodeName == "" {
				return false, err
			}
			pod = found.Items[0]
			return pod.Status.Phase == corev1.PodRunning && runningBoundImage(&pod, Binding{Container: container, Image: image}), nil
		})
		mustRehearse(t, "wait for the owning workload Pod to run the pinned fixture image", err)
		return pod
	}
	pod := running("app=diagnostic-fixture", "front")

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
	testkit.Require(t, !(len(leaf.DNSNames) != 1 || len(leaf.ExtKeyUsage) != 1), "the fixture leaf was authorized for more than one identity or use")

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

	workerLabels := map[string]string{"app": "observer-fixture"}
	daemon, err := admin.AppsV1().DaemonSets(ns.Name).Create(ctx, &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{Name: "observer"},
		Spec: appsv1.DaemonSetSpec{Selector: &metav1.LabelSelector{MatchLabels: workerLabels},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: workerLabels}, Spec: corev1.PodSpec{
				ServiceAccountName: worker.Name, AutomountServiceAccountToken: &no,
				Containers: []corev1.Container{{Name: "observation", Image: image, ImagePullPolicy: corev1.PullNever}},
			}}},
	}, create)
	mustRehearse(t, "create the observer workload fixture", err)
	workerPod := running("app=observer-fixture", "observation")
	workerToken := mint(worker.Name, []string{Audience}, &authv1.BoundObjectReference{
		APIVersion: "v1", Kind: "Pod", Name: workerPod.Name, UID: workerPod.UID,
	})
	signer, err = New(kube, ca, key, []Binding{binding, {
		Namespace: ns.Name, ServiceAccount: worker.Name, ServiceAccountUID: string(worker.UID),
		Kind: "DaemonSet", Name: daemon.Name, UID: string(daemon.UID), Container: "observation", Image: image, Role: Worker,
	}})
	mustRehearse(t, "configure both diagnostic identities", err)
	rehearseMutualTLS(t, ctx, signer, ns.Name, string(pod.UID), name, bound, workerToken)
}

func rehearseMutualTLS(t *testing.T, ctx context.Context, signer *Issuer, namespace, uid, frontName, frontToken, workerToken string) {
	t.Helper()
	cfg := signer.Server("")
	enrollment := httptest.NewUnstartedServer(cfg.Handler)
	enrollment.TLS = cfg.TLSConfig.Clone()
	enrollment.StartTLS()
	defer enrollment.Close()
	trustFile := filepath.Join(t.TempDir(), "diagnostic-ca.crt")
	err := os.WriteFile(trustFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: signer.ca.Raw}), 0400)
	mustRehearse(t, "write disposable diagnostic trust separately from bundles", err)
	fetch := func(token string) observationdiagnostics.FetchCertificate {
		t.Helper()
		issuerCA := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: enrollment.Certificate().Raw})
		get, err := observationdiagnostics.HTTPSCertificateFetcher(enrollment.URL, issuerCA,
			func() ([]byte, error) { return []byte(token), nil })
		mustRehearse(t, "create enrollment HTTPS client", err)
		return get
	}
	frontDir, workerDir := t.TempDir(), t.TempDir()
	frontRefresh, err := observationdiagnostics.NewServerRenewalWithTrust(frontDir, trustFile, namespace, uid, observationdiagnostics.Front, fetch(frontToken))
	mustRehearse(t, "configure Front renewal", err)
	workerRefresh, err := observationdiagnostics.NewWorkerRenewalWithTrust(workerDir, trustFile, fetch(workerToken))
	mustRehearse(t, "configure observer renewal", err)
	_, err = frontRefresh.Refresh(ctx)
	mustRehearse(t, "enroll Front over HTTPS via real TokenReview", err)
	_, err = workerRefresh.Refresh(ctx)
	mustRehearse(t, "enroll observer over HTTPS via real TokenReview", err)
	wrongRole, err := observationdiagnostics.NewWorkerRenewalWithTrust(t.TempDir(), trustFile, fetch(frontToken))
	mustRehearse(t, "configure role mismatch test", err)
	if _, err := wrongRole.Refresh(ctx); err == nil {
		t.Fatal("a genuine Front token produced an accepted observer credential")
	}

	server, listener, err := observationdiagnostics.ListenWithTrust("127.0.0.1:0", frontDir, trustFile, namespace, uid, observationdiagnostics.Front,
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "{\"ready\":true}\n") }))
	mustRehearse(t, "open the scoped Front diagnostic listener", err)
	server.ErrorLog = log.New(io.Discard, "", 0) // Negative test handshakes are expected.
	go func() { _ = server.Serve(listener) }()
	defer server.Close()
	defer listener.Close()

	clientCert := func(dir string) tls.Certificate {
		t.Helper()
		bundle, err := os.ReadFile(filepath.Join(dir, "credentials.pem"))
		mustRehearse(t, "read disposable issued bundle", err)
		pair, err := tls.X509KeyPair(bundle, bundle)
		mustRehearse(t, "load disposable issued bundle", err)
		return pair
	}
	roots := x509.NewCertPool()
	roots.AddCert(signer.ca)
	workerCert, frontCert := clientCert(workerDir), clientCert(frontDir)
	passivePath := frontnetwork.PassivePath + "?" + frontnetwork.PassiveStatsQuery
	for _, tc := range []struct {
		label, method, path, sni string
		certs                    []tls.Certificate
		want                     int
	}{
		{"approved read", http.MethodGet, passivePath, frontName, []tls.Certificate{workerCert}, http.StatusOK},
		{"health is separate", http.MethodGet, "/readyz", frontName, []tls.Certificate{workerCert}, http.StatusNotFound},
		{"diagnostics cannot mutate", http.MethodPost, passivePath, frontName, []tls.Certificate{workerCert}, http.StatusNotFound},
		{"no credentials", http.MethodGet, passivePath, frontName, nil, 0},
		{"wrong peer use", http.MethodGet, passivePath, frontName, []tls.Certificate{frontCert}, 0},
		{"old serving Pod cannot claim replacement identity", http.MethodGet, passivePath,
			"replacement-pod." + namespace + ".front.observation.fugue.internal", []tls.Certificate{workerCert}, 0},
	} {
		req, err := http.NewRequestWithContext(ctx, tc.method, "https://"+listener.Addr().String()+tc.path, nil)
		mustRehearse(t, "create local diagnostic probe", err)
		transport := &http.Transport{TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS13, RootCAs: roots, ServerName: tc.sni, Certificates: tc.certs,
		}, DisableKeepAlives: true}
		client := &http.Client{Transport: transport, Timeout: 5 * time.Second}
		resp, err := client.Do(req)
		transport.CloseIdleConnections()
		if tc.want == 0 {
			if resp != nil {
				_ = resp.Body.Close()
			}
			if err == nil {
				t.Fatalf("%s unexpectedly completed TLS", tc.label)
			}
			continue
		}
		mustRehearse(t, tc.label, err)
		data, err := io.ReadAll(io.LimitReader(resp.Body, 256))
		_ = resp.Body.Close()
		mustRehearse(t, "read diagnostic response", err)
		testkit.Requiref(t, !(resp.StatusCode != tc.want || tc.want == http.StatusOK && string(data) != "{\"ready\":true}\n"), "%s returned %d; want %d", tc.label, resp.StatusCode, tc.want)
	}
}
