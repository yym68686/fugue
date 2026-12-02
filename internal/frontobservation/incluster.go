package frontobservation

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/passiveasn/observation"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/rest"
)

const metadataReadLimit = 16 << 20

// InCluster reads the selected Front under the caller's own Kubernetes
// service account. It exposes no general proxy or mutation method.
type InCluster struct {
	namespace string
	baseURL   string
	client    *http.Client
}

func NewInCluster(namespace string) (*InCluster, error) {
	if len(validation.IsDNS1123Label(namespace)) != 0 {
		return nil, errors.New("invalid Front observation namespace")
	}
	config, err := rest.InClusterConfig()
	if err != nil {
		return nil, errors.New("Front observation service account unavailable")
	}
	config.Timeout = 5 * time.Second
	client, err := rest.HTTPClientFor(config)
	if err != nil {
		return nil, errors.New("Front observation transport unavailable")
	}
	return newClusterReader(namespace, config.Host, client), nil
}

func newClusterReader(namespace, baseURL string, client *http.Client) *InCluster {
	withoutRedirects := *client
	withoutRedirects.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &InCluster{namespace: namespace, baseURL: baseURL, client: &withoutRedirects}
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
	// Resolve and ReadPassive construct paths internally; never use a URL
	// from a cluster response as a destination for the bearer token.
	if !strings.HasPrefix(path, "/api/") && !strings.HasPrefix(path, "/apis/") {
		return errors.New("invalid Front observation path")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return errors.New("invalid Front observation request")
	}
	req.Header.Set("Accept", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		return errors.New("Front observation transport failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return errors.New("Front observation read rejected")
	}
	bounded := &io.LimitedReader{R: resp.Body, N: limit + 1}
	decoder := json.NewDecoder(bounded)
	if strict {
		decoder.DisallowUnknownFields()
	}
	if decoder.Decode(out) != nil || decoder.Decode(&struct{}{}) != io.EOF || bounded.N == 0 {
		return errors.New("invalid or over-budget Front observation response")
	}
	return nil
}
