package frontobservation

import (
	"context"
	"errors"
	"net/http"

	"fugue/internal/model"
	"fugue/internal/observationkube"
	"fugue/internal/passiveasn/observation"
	"k8s.io/apimachinery/pkg/util/validation"
)

const metadataReadLimit = 16 << 20

// InCluster reads the selected Front under the caller's own Kubernetes
// service account. It exposes no general proxy or mutation method.
type InCluster struct {
	namespace string
	client    *observationkube.Client
}

func NewInCluster(namespace string) (*InCluster, error) {
	if len(validation.IsDNS1123Label(namespace)) != 0 {
		return nil, errors.New("invalid Front observation namespace")
	}
	client, err := observationkube.NewInCluster()
	if err != nil {
		return nil, errors.New("Front observation transport unavailable")
	}
	return &InCluster{namespace: namespace, client: client}, nil
}

func newClusterReader(namespace, baseURL string, client *http.Client) *InCluster {
	return &InCluster{namespace: namespace, client: observationkube.New(baseURL, client)}
}

func (c *InCluster) Collect(ctx context.Context, nodes []model.EdgeNode) []observation.FrontRead {
	metadata := func(ctx context.Context, path string, out any) error {
		return c.read(ctx, path, out, metadataReadLimit, false)
	}
	proxy := func(ctx context.Context, path string, out any, maximum int64) error {
		return c.read(ctx, path, out, maximum, true)
	}
	return CollectPassive(ctx, metadata, proxy, c.namespace, nodes)
}

func (c *InCluster) CloseIdleConnections() { c.client.CloseIdleConnections() }

func (c *InCluster) read(ctx context.Context, path string, out any, limit int64, strict bool) error {
	return c.client.Read(ctx, path, out, limit, strict)
}
