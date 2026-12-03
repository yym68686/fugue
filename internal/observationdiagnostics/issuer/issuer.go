// Package issuer binds short-lived diagnostic certificates to reviewed
// service-account Pod tokens and explicitly admitted workloads.
package issuer

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"errors"
	"math/big"
	"regexp"
	"strings"
	"time"

	"fugue/internal/inputarchive"
	"fugue/internal/observationdiagnostics"
	appsv1 "k8s.io/api/apps/v1"
	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	Audience = "passive-asn-diagnostic-issuer.fugue.internal"
	Worker   = "worker"
	lifetime = 10 * time.Minute
)

var (
	ErrDenied      = errors.New("diagnostic credential request denied")
	ErrUnavailable = errors.New("diagnostic issuer unavailable")
	digestImage    = regexp.MustCompile(`^[a-z0-9][a-z0-9./:_-]*@sha256:[a-f0-9]{64}$`)
)

// Cluster must use an authenticated connection to the production API server.
// The issuer needs only TokenReview creation and reads of Pods and ReplicaSets.
type Cluster interface {
	ReviewToken(context.Context, authv1.TokenReviewSpec) (authv1.TokenReviewStatus, error)
	Pod(context.Context, string, string) (*corev1.Pod, error)
	ReplicaSet(context.Context, string, string) (*appsv1.ReplicaSet, error)
}

// Binding authorizes a particular rollout identity. Both the service account
// and the owning workload are pinned to their incarnations. The digest is the
// permitted container image; callers cannot select the role or SAN.
type Binding struct {
	Namespace         string `json:"namespace"`
	ServiceAccount    string `json:"serviceAccount"`
	ServiceAccountUID string `json:"serviceAccountUID"`
	Kind              string `json:"kind"`
	Name              string `json:"name"`
	UID               string `json:"uid"`
	Container         string `json:"container"`
	Image             string `json:"image"`
	RollbackImage     string `json:"rollbackImage,omitempty"`
	Role              string `json:"role"`
}

type Issuer struct {
	cluster  Cluster
	ca       *x509.Certificate
	key      crypto.Signer
	bindings []Binding
	now      func() time.Time
}

// NewDenyAll serves the same enrollment protocol without a Kubernetes
// client, admitted workloads, or a signing key. It cannot issue a leaf.
func NewDenyAll() *Issuer { return &Issuer{} }

// VerifyReviewer fails readiness before exposing the network listener when
// the selected enrollment workload cannot reach the authenticated review API.
// This uses a synthetic invalid credential and cannot mint a leaf.
func (i *Issuer) VerifyReviewer(ctx context.Context) error {
	if i.cluster == nil || len(i.bindings) == 0 {
		return ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	status, err := i.cluster.ReviewToken(ctx, authv1.TokenReviewSpec{
		Token: "invalid-diagnostic-review-readiness-check", Audiences: []string{Audience},
	})
	if err != nil || status.Authenticated || ctx.Err() != nil {
		return ErrUnavailable
	}
	return nil
}

func New(cluster Cluster, ca *x509.Certificate, key crypto.Signer, bindings []Binding) (*Issuer, error) {
	if cluster == nil || ca == nil || key == nil || !ca.BasicConstraintsValid || !ca.IsCA ||
		ca.KeyUsage&x509.KeyUsageCertSign == 0 || !publicKeysEqual(key.Public(), ca.PublicKey) ||
		len(bindings) == 0 || len(bindings) > 64 {
		return nil, ErrUnavailable
	}
	seen := map[[3]string]bool{}
	for _, b := range bindings {
		k := [3]string{b.Namespace, b.Kind, b.Name}
		if !validLabel(b.Namespace) || !validName(b.ServiceAccount) ||
			!validLabel(b.ServiceAccountUID) || !validName(b.Name) || !validLabel(b.UID) ||
			!validLabel(b.Container) || !digestImage.MatchString(b.Image) || seen[k] ||
			(b.RollbackImage != "" && (!digestImage.MatchString(b.RollbackImage) ||
				strings.SplitN(b.Image, "@", 2)[0] != strings.SplitN(b.RollbackImage, "@", 2)[0] || b.RollbackImage == b.Image)) ||
			(b.Kind != "Deployment" && b.Kind != "DaemonSet") ||
			(b.Role != Worker && b.Role != observationdiagnostics.Front && b.Role != observationdiagnostics.DNS) {
			return nil, ErrUnavailable
		}
		seen[k] = true
	}
	return &Issuer{cluster: cluster, ca: ca, key: key, bindings: append([]Binding(nil), bindings...), now: time.Now}, nil
}

func validName(s string) bool  { return s != "" && len(validation.IsDNS1123Subdomain(s)) == 0 }
func validLabel(s string) bool { return s != "" && len(validation.IsDNS1123Label(s)) == 0 }

func publicKeysEqual(a, b any) bool {
	if k, ok := a.(*ecdsa.PublicKey); ok {
		if other, ok := b.(*ecdsa.PublicKey); ok {
			return k.Equal(other)
		}
	}
	return false
}

func oneExtra(status authv1.TokenReviewStatus, key string) string {
	values := status.User.Extra["authentication.kubernetes.io/"+key]
	if len(values) != 1 {
		return ""
	}
	return values[0]
}

func owner(object metav1.Object) (metav1.OwnerReference, bool) {
	var result metav1.OwnerReference
	for _, ref := range object.GetOwnerReferences() {
		if ref.Controller == nil || !*ref.Controller {
			continue
		}
		if result.UID != "" || ref.APIVersion != "apps/v1" || !validName(ref.Name) || !validLabel(string(ref.UID)) {
			return metav1.OwnerReference{}, false
		}
		result = ref
	}
	return result, result.UID != ""
}

func runningBoundImage(pod *corev1.Pod, b Binding) bool {
	var image string
	for _, container := range pod.Spec.Containers {
		if container.Name != b.Container {
			continue
		}
		if image != "" || !(container.Image == b.Image || b.RollbackImage != "" && container.Image == b.RollbackImage) {
			return false
		}
		image = container.Image
	}
	if image == "" {
		return false
	}
	matched := false
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name != b.Container {
			continue
		}
		// Require runtime confirmation of the very same named image, not a
		// local config hash or an independently authorized rollback image.
		// Readiness may depend on obtaining a diagnostic leaf, so require
		// Running, but not Ready. Enrollment cannot gate container startup.
		if matched || status.State.Running == nil || status.ContainerID == "" ||
			strings.TrimPrefix(status.ImageID, "docker-pullable://") != image {
			return false
		}
		matched = true
	}
	return matched
}

func (i *Issuer) admitted(ctx context.Context, status authv1.TokenReviewStatus) (Binding, string, error) {
	parts := strings.Split(status.User.Username, ":")
	podName, podUID := oneExtra(status, "pod-name"), oneExtra(status, "pod-uid")
	if !status.Authenticated || status.Error != "" || len(status.Audiences) != 1 ||
		status.Audiences[0] != Audience || len(parts) != 4 ||
		parts[0] != "system" || parts[1] != "serviceaccount" || !validLabel(parts[2]) ||
		!validName(parts[3]) || !validLabel(status.User.UID) || !validName(podName) || !validLabel(podUID) {
		return Binding{}, "", ErrDenied
	}
	namespace, account := parts[2], parts[3]
	var candidates []Binding
	for _, b := range i.bindings {
		if b.Namespace == namespace && b.ServiceAccount == account && b.ServiceAccountUID == status.User.UID {
			candidates = append(candidates, b)
		}
	}
	if len(candidates) == 0 {
		return Binding{}, "", ErrDenied
	}
	pod, err := i.cluster.Pod(ctx, namespace, podName)
	if err != nil {
		return Binding{}, "", ErrUnavailable
	}
	if pod == nil || pod.Namespace != namespace || pod.Name != podName || string(pod.UID) != podUID ||
		pod.DeletionTimestamp != nil || pod.Spec.ServiceAccountName != account || pod.Spec.NodeName == "" ||
		pod.Status.Phase != corev1.PodRunning {
		return Binding{}, "", ErrDenied
	}
	ref, ok := owner(pod)
	if !ok {
		return Binding{}, "", ErrDenied
	}
	if ref.Kind == "ReplicaSet" {
		rs, err := i.cluster.ReplicaSet(ctx, namespace, ref.Name)
		if err != nil {
			return Binding{}, "", ErrUnavailable
		}
		if rs == nil || rs.Namespace != namespace || rs.Name != ref.Name || rs.UID != ref.UID || rs.DeletionTimestamp != nil {
			return Binding{}, "", ErrDenied
		}
		ref, ok = owner(rs)
		if !ok || ref.Kind != "Deployment" {
			return Binding{}, "", ErrDenied
		}
	} else if ref.Kind != "DaemonSet" {
		return Binding{}, "", ErrDenied
	}
	for _, b := range candidates {
		if ref.Kind != b.Kind || ref.Name != b.Name || string(ref.UID) != b.UID {
			continue
		}
		if runningBoundImage(pod, b) {
			return b, podUID, nil
		}
	}
	return Binding{}, "", ErrDenied
}

// Issue accepts only an identity-free, self-signed P-256 CSR. The response is
// one DER leaf; the caller retains its key and obtains the CA out of band.
func (i *Issuer) Issue(ctx context.Context, token string, derCSR []byte) ([]byte, error) {
	if len(i.bindings) == 0 || !inputarchive.PodTokenHasExclusiveAudience(token, Audience) ||
		len(derCSR) == 0 || len(derCSR) > 1024 {
		return nil, ErrDenied
	}
	csr, err := x509.ParseCertificateRequest(derCSR)
	if err != nil || len(csr.Subject.Names) != 0 || len(csr.Extensions) != 0 || len(csr.Attributes) != 0 {
		return nil, ErrDenied
	}
	key, ok := csr.PublicKey.(*ecdsa.PublicKey)
	if !ok || key.Curve != elliptic.P256() || csr.SignatureAlgorithm != x509.ECDSAWithSHA256 || csr.CheckSignature() != nil {
		return nil, ErrDenied
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	status, err := i.cluster.ReviewToken(ctx, authv1.TokenReviewSpec{Token: token, Audiences: []string{Audience}})
	if err != nil {
		return nil, ErrUnavailable
	}
	binding, uid, err := i.admitted(ctx, status)
	if err != nil {
		return nil, err
	}
	now := i.now().UTC().Truncate(time.Second)
	if ctx.Err() != nil || now.Before(i.ca.NotBefore) || now.Add(lifetime).After(i.ca.NotAfter) {
		return nil, ErrUnavailable
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return nil, ErrUnavailable
	}
	name, usage := observationdiagnostics.WorkerName, x509.ExtKeyUsageClientAuth
	if binding.Role != Worker {
		name, err = observationdiagnostics.ServerName(binding.Namespace, uid, binding.Role)
		if err != nil {
			return nil, ErrDenied
		}
		usage = x509.ExtKeyUsageServerAuth
	}
	cert, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber: serial.Add(serial, big.NewInt(1)), DNSNames: []string{name},
		NotBefore: now, NotAfter: now.Add(lifetime), BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage},
	}, i.ca, key, i.key)
	if err != nil {
		return nil, ErrUnavailable
	}
	return cert, nil
}
