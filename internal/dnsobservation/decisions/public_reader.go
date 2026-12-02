package decisions

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"time"

	"fugue/internal/observationkube"
	"fugue/internal/passiveasn/observation"
	"fugue/internal/platformcontrol"
	"fugue/internal/servingidentity"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

// PublicReader observes a verified public DNS backend directly through the
// caller's Kubernetes account. It cannot select consumers or publish state.
type PublicReader struct {
	namespace string
	client    *observationkube.Client
}

func NewPublicReader(namespace string, client *observationkube.Client) (*PublicReader, error) {
	if len(validation.IsDNS1123Label(namespace)) != 0 || client == nil {
		return nil, errors.New("invalid DNS observation transport")
	}
	return &PublicReader{namespace: namespace, client: client}, nil
}

func NewInCluster(namespace string) (*PublicReader, error) {
	client, err := observationkube.NewInCluster()
	if err != nil {
		return nil, err
	}
	return NewPublicReader(namespace, client)
}

func (r *PublicReader) CloseIdleConnections() { r.client.CloseIdleConnections() }

func (r *PublicReader) inspect(ctx context.Context, claims platformcontrol.PlatformComponentIdentityClaims, read func(context.Context, corev1.Pod, corev1.Service, bool) int) int {
	if r == nil || len(validation.IsDNS1123Subdomain(claims.NodeID)) != 0 {
		return http.StatusForbidden
	}
	metadata := func(ctx context.Context, path string, out any) error {
		return r.client.Read(ctx, path, out, 16<<20, false)
	}
	return servingidentity.InspectPublicDNS(ctx, r.namespace, claims, false, servingidentity.DNSPublicReads{
		Metadata: func(ctx context.Context, _ string, path string, out any) error { return metadata(ctx, path, out) },
		Node: func(ctx context.Context, name string, out *corev1.Node) error {
			return metadata(ctx, "/api/v1/nodes/"+url.PathEscape(name), out)
		},
		Revision: func(ctx context.Context, _, path, kind string, out *servingidentity.ObjectRevision) error {
			var object struct {
				Kind     string                         `json:"kind"`
				Metadata servingidentity.ObjectRevision `json:"metadata"`
			}
			if err := metadata(ctx, path, &object); err != nil || (object.Kind != "" && object.Kind != kind) {
				return errors.New("DNS observation revision unavailable")
			}
			*out = object.Metadata
			return nil
		},
	}, read)
}

func (r *PublicReader) Inspect(ctx context.Context, claims platformcontrol.PlatformComponentIdentityClaims) int {
	return r.inspect(ctx, claims, nil)
}

// ReadSelected discards even a successful diagnostic response if any
// validated transport binding changes before the final metadata recheck.
func (r *PublicReader) ReadSelected(ctx context.Context, claims platformcontrol.PlatformComponentIdentityClaims) (observation.DNSRead, error) {
	var result observation.DNSRead
	status := r.inspect(ctx, claims, func(ctx context.Context, pod corev1.Pod, service corev1.Service, _ bool) int {
		snapshot, err := Read(ctx, func(ctx context.Context, path string, out any, maximum int64) error {
			return r.client.Read(ctx, path, out, maximum, true)
		}, pod, service, claims.NodeID, "", "", 16)
		if err != nil {
			return http.StatusServiceUnavailable
		}
		result.Snapshot = snapshot
		result.PodUID = string(pod.UID)
		return http.StatusOK
	})
	if status != http.StatusOK {
		return observation.DNSRead{}, errors.New("selected DNS observation backend changed or unavailable")
	}
	result.EvaluatedAt = time.Now().UTC()
	result.ScopeKey = claims.ScopeKey
	return result, nil
}
