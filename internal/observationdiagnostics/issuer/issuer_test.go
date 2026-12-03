package issuer

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"errors"
	"math/big"
	"strings"
	"testing"
	"time"

	"fugue/internal/observationdiagnostics"
	appsv1 "k8s.io/api/apps/v1"
	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

type testCluster struct {
	t         *testing.T
	status    authv1.TokenReviewStatus
	pod       *corev1.Pod
	rs        *appsv1.ReplicaSet
	reviewErr error
	reviews   int
}

func (f *testCluster) ReviewToken(ctx context.Context, spec authv1.TokenReviewSpec) (authv1.TokenReviewStatus, error) {
	f.reviews++
	if d, ok := ctx.Deadline(); !ok || time.Until(d) > 4*time.Second {
		f.t.Fatal("missing review deadline")
	}
	if spec.Token != token(`["`+Audience+`"]`) || len(spec.Audiences) != 1 || spec.Audiences[0] != Audience {
		f.t.Fatal("unexpected review token or audience")
	}
	return f.status, f.reviewErr
}

func (f *testCluster) Pod(_ context.Context, namespace, name string) (*corev1.Pod, error) {
	if namespace != "system" || name != "fixture-pod" {
		f.t.Fatal("unexpected pod lookup")
	}
	return f.pod, nil
}

func (f *testCluster) ReplicaSet(_ context.Context, namespace, name string) (*appsv1.ReplicaSet, error) {
	if namespace != "system" || name != "fixture-rs" {
		f.t.Fatal("unexpected ReplicaSet lookup")
	}
	return f.rs, nil
}

func token(audiences string) string {
	// Syntax preflight only. The fake API server controls authentication.
	return "e30." + base64.RawURLEncoding.EncodeToString([]byte(`{"aud":`+audiences+`}`)) + ".eA"
}

func newKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func csrFor(t *testing.T, key *ecdsa.PrivateKey, template *x509.CertificateRequest) []byte {
	t.Helper()
	der, err := x509.CreateCertificateRequest(rand.Reader, template, key)
	if err != nil {
		t.Fatal(err)
	}
	return der
}

func testCA(t *testing.T, now time.Time) (*x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	k := newKey(t)
	cert := &x509.Certificate{
		Subject: pkix.Name{CommonName: "diagnostics-test-ca"}, SerialNumber: big.NewInt(1),
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, k.Public(), k)
	if err != nil {
		t.Fatal(err)
	}
	result, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return result, k
}

func ref(kind, name, uid string) metav1.OwnerReference {
	controller := true
	return metav1.OwnerReference{APIVersion: "apps/v1", Kind: kind, Name: name, UID: types.UID(uid), Controller: &controller}
}

func fixture(t *testing.T, kind, role string) (*Issuer, *testCluster, Binding) {
	t.Helper()
	binding := Binding{
		Namespace: "system", ServiceAccount: "diagnostics", ServiceAccountUID: "sa-uid",
		Kind: kind, Name: "fixture", UID: "workload-uid",
		Container: "diagnostics", Image: "registry.example/diagnostics@sha256:" + strings.Repeat("a", 64), Role: role,
	}
	owner := ref(kind, binding.Name, binding.UID)
	cluster := &testCluster{
		t: t,
		status: authv1.TokenReviewStatus{Authenticated: true, Audiences: []string{Audience}, User: authv1.UserInfo{
			Username: "system:serviceaccount:system:diagnostics", UID: "sa-uid",
			Extra: map[string]authv1.ExtraValue{
				"authentication.kubernetes.io/pod-name": {"fixture-pod"},
				"authentication.kubernetes.io/pod-uid":  {"pod-uid"},
			},
		}},
		pod: &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "fixture-pod", Namespace: "system", UID: "pod-uid", OwnerReferences: []metav1.OwnerReference{owner}},
			Spec: corev1.PodSpec{ServiceAccountName: binding.ServiceAccount, NodeName: "fixture-node",
				Containers: []corev1.Container{{Name: binding.Container, Image: binding.Image}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{
				Name: binding.Container, ImageID: binding.Image, ContainerID: "containerd://fixture",
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}}},
		},
	}
	if kind == "Deployment" {
		cluster.pod.OwnerReferences[0] = ref("ReplicaSet", "fixture-rs", "rs-uid")
		cluster.rs = &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{
			Name: "fixture-rs", Namespace: "system", UID: "rs-uid", OwnerReferences: []metav1.OwnerReference{owner},
		}}
	}
	now := time.Now().UTC().Truncate(time.Second)
	ca, key := testCA(t, now)
	issuer, err := New(cluster, ca, key, []Binding{binding})
	if err != nil {
		t.Fatal(err)
	}
	issuer.now = func() time.Time { return now }
	return issuer, cluster, binding
}

func TestIssueDerivesSinglePurposeIdentity(t *testing.T) {
	for _, tc := range []struct {
		role, kind, name string
		allowed, denied  x509.ExtKeyUsage
	}{
		{Worker, "Deployment", observationdiagnostics.WorkerName, x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		{observationdiagnostics.Front, "DaemonSet", "pod-uid.system.front.observation.fugue.internal", x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		{observationdiagnostics.DNS, "Deployment", "pod-uid.system.dns.observation.fugue.internal", x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	} {
		t.Run(tc.role, func(t *testing.T) {
			i, cluster, _ := fixture(t, tc.kind, tc.role)
			key := newKey(t)
			der, err := i.Issue(t.Context(), token(`["`+Audience+`"]`), csrFor(t, key, &x509.CertificateRequest{}))
			if err != nil {
				t.Fatal(err)
			}
			cert, err := x509.ParseCertificate(der)
			if err != nil {
				t.Fatal(err)
			}
			if cert.IsCA || cert.KeyUsage != x509.KeyUsageDigitalSignature || len(cert.DNSNames) != 1 || cert.DNSNames[0] != tc.name ||
				!cert.NotBefore.Equal(i.now()) || cert.NotAfter.Sub(cert.NotBefore) != lifetime ||
				!key.PublicKey.Equal(cert.PublicKey) || cluster.reviews != 1 {
				t.Fatal("leaf does not match the admitted identity, purpose, lifetime or public key")
			}
			roots := x509.NewCertPool()
			roots.AddCert(i.ca)
			options := x509.VerifyOptions{DNSName: tc.name, Roots: roots, CurrentTime: i.now(), KeyUsages: []x509.ExtKeyUsage{tc.allowed}}
			if _, err := cert.Verify(options); err != nil {
				t.Fatal(err)
			}
			options.KeyUsages = []x509.ExtKeyUsage{tc.denied}
			if _, err := cert.Verify(options); err == nil {
				t.Fatal("leaf verifies for the opposite TLS usage")
			}
		})
	}
}

func TestIssueRefusesUnapprovedOrReplacedWorkload(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*testCluster)
	}{
		{"review not authenticated", func(c *testCluster) { c.status.Authenticated = false }},
		{"review missing audience", func(c *testCluster) { c.status.Audiences = nil }},
		{"review other audience", func(c *testCluster) { c.status.Audiences = []string{"other"} }},
		{"review error", func(c *testCluster) { c.status.Error = "unexpected reviewer error" }},
		{"different account UID", func(c *testCluster) { c.status.User.UID = "replaced-sa" }},
		{"ambiguous pod claim", func(c *testCluster) {
			c.status.User.Extra["authentication.kubernetes.io/pod-uid"] = []string{"pod-uid", "other"}
		}},
		{"replaced pod", func(c *testCluster) { c.pod.UID = "replacement-pod" }},
		{"terminating pod", func(c *testCluster) { when := metav1.Now(); c.pod.DeletionTimestamp = &when }},
		{"terminated pod", func(c *testCluster) { c.pod.Status.Phase = corev1.PodSucceeded }},
		{"pending pod", func(c *testCluster) { c.pod.Status.Phase = corev1.PodPending }},
		{"missing container status", func(c *testCluster) { c.pod.Status.ContainerStatuses = nil }},
		{"container not running", func(c *testCluster) { c.pod.Status.ContainerStatuses[0].State = corev1.ContainerState{} }},
		{"no runtime container identity", func(c *testCluster) { c.pod.Status.ContainerStatuses[0].ContainerID = "" }},
		{"runtime reports hash only", func(c *testCluster) {
			c.pod.Status.ContainerStatuses[0].ImageID = "sha256:" + strings.Repeat("a", 64)
		}},
		{"different runtime image", func(c *testCluster) {
			c.pod.Status.ContainerStatuses[0].ImageID = "registry.example/other@sha256:" + strings.Repeat("a", 64)
		}},
		{"ambiguous runtime status", func(c *testCluster) {
			c.pod.Status.ContainerStatuses = append(c.pod.Status.ContainerStatuses, c.pod.Status.ContainerStatuses[0])
		}},
		{"pod account changed", func(c *testCluster) { c.pod.Spec.ServiceAccountName = "other" }},
		{"recreated replica set", func(c *testCluster) { c.rs.UID = "replacement-rs" }},
		{"replaced workload", func(c *testCluster) { c.rs.OwnerReferences[0].UID = "replacement-deployment" }},
		{"direct deployment owner", func(c *testCluster) { c.pod.OwnerReferences = c.rs.OwnerReferences }},
		{"different digest", func(c *testCluster) {
			c.pod.Spec.Containers[0].Image = "registry.example/diagnostics@sha256:" + strings.Repeat("b", 64)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			i, cluster, _ := fixture(t, "Deployment", Worker)
			tc.change(cluster)
			if out, err := i.Issue(t.Context(), token(`["`+Audience+`"]`), csrFor(t, newKey(t), &x509.CertificateRequest{})); len(out) != 0 || !errors.Is(err, ErrDenied) {
				t.Fatalf("credential issued or wrong error: %v", err)
			}
		})
	}
}

func TestIssueRejectsAmbiguousAudienceAndCallerIdentityBeforeReview(t *testing.T) {
	i, cluster, _ := fixture(t, "Deployment", Worker)
	key := newKey(t)
	valid := token(`["` + Audience + `"]`)
	pkcs10 := csrFor(t, key, &x509.CertificateRequest{})
	tampered := append([]byte(nil), pkcs10...)
	tampered[len(tampered)-1] ^= 1
	for _, tc := range []struct {
		token string
		csr   []byte
	}{
		{token(`["` + Audience + `","api"]`), pkcs10},
		{token(`["other"]`), pkcs10},
		{valid, csrFor(t, key, &x509.CertificateRequest{Subject: pkix.Name{CommonName: "requested-name"}})},
		{valid, csrFor(t, key, &x509.CertificateRequest{DNSNames: []string{"requested.example"}})},
		{valid, tampered},
		{valid, make([]byte, 1025)},
	} {
		if out, err := i.Issue(t.Context(), tc.token, tc.csr); len(out) != 0 || !errors.Is(err, ErrDenied) {
			t.Fatalf("unexpected credential or error: %v", err)
		}
	}
	if cluster.reviews != 0 {
		t.Fatal("invalid requests reached TokenReview")
	}
}

func TestIssueFailsClosedOnReviewAndShortCALifetime(t *testing.T) {
	i, cluster, binding := fixture(t, "Deployment", Worker)
	if _, err := New(cluster, i.ca, newKey(t), []Binding{binding}); !errors.Is(err, ErrUnavailable) {
		t.Fatal("accepted mismatched CA key")
	}
	if _, err := New(cluster, i.ca, i.key, []Binding{binding, binding}); !errors.Is(err, ErrUnavailable) {
		t.Fatal("accepted ambiguous binding")
	}
	valid := token(`["` + Audience + `"]`)
	der := csrFor(t, newKey(t), &x509.CertificateRequest{})
	cluster.reviewErr = errors.New("private upstream detail")
	if _, err := i.Issue(t.Context(), valid, der); err != ErrUnavailable {
		t.Fatalf("review did not fail closed: %v", err)
	}
	cluster.reviewErr = nil
	i.now = func() time.Time { return i.ca.NotAfter.Add(-time.Minute) }
	if _, err := i.Issue(t.Context(), valid, der); err != ErrUnavailable {
		t.Fatalf("leaf would outlive its CA: %v", err)
	}
}

func TestIssueAdmitsOnlyExplicitRollbackImage(t *testing.T) {
	i, cluster, binding := fixture(t, "Deployment", Worker)
	binding.RollbackImage = "registry.example/diagnostics@sha256:" + strings.Repeat("b", 64)
	withRollback, err := New(cluster, i.ca, i.key, []Binding{binding})
	if err != nil {
		t.Fatal(err)
	}
	cluster.pod.Spec.Containers[0].Image = binding.RollbackImage
	valid := token(`["` + Audience + `"]`)
	der := csrFor(t, newKey(t), &x509.CertificateRequest{})
	if _, err := i.Issue(t.Context(), valid, der); !errors.Is(err, ErrDenied) {
		t.Fatal("undeclared rollback image admitted")
	}
	if _, err := withRollback.Issue(t.Context(), valid, der); !errors.Is(err, ErrDenied) {
		t.Fatal("issued while the running image still differed from the spec")
	}
	cluster.pod.Status.ContainerStatuses[0].ImageID = "docker-pullable://" + binding.RollbackImage
	if _, err := withRollback.Issue(t.Context(), valid, der); err != nil {
		t.Fatalf("declared rollback image rejected: %v", err)
	}
	binding.RollbackImage = "wrong.example/diagnostics@sha256:" + strings.Repeat("b", 64)
	if _, err := New(cluster, i.ca, i.key, []Binding{binding}); !errors.Is(err, ErrUnavailable) {
		t.Fatal("accepted rollback from a different repository")
	}
}
