package backupworker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"fugue/internal/kubelease"

	coordinationv1 "k8s.io/api/coordination/v1"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/client-go/rest"
)

// Kubernetes serves the worker's Longhorn and Lease ports with in-cluster
// credentials. The client-go transport refreshes the projected token.
type Kubernetes struct {
	baseURL string
	client  *http.Client
}

var _ LonghornClient = (*Kubernetes)(nil)
var _ kubelease.Client = (*Kubernetes)(nil)

func NewKubernetes() (*Kubernetes, error) {
	config, err := rest.InClusterConfig()
	if err != nil {
		return nil, err
	}
	return newKubernetes(config)
}

// Recovery uses an explicit, independently provisioned API identity. Never
// fall back to the controller's in-cluster client.
func NewDrillClient(host, caFile, tokenFile string) (*Kubernetes, error) {
	if !strings.HasPrefix(host, "https://") || caFile == "" || tokenFile == "" {
		return nil, errors.New("isolated Kubernetes target required")
	}
	return newKubernetes(&rest.Config{Host: host, BearerTokenFile: tokenFile, TLSClientConfig: rest.TLSClientConfig{CAFile: caFile}})
}

func newKubernetes(config *rest.Config) (*Kubernetes, error) {
	config.Timeout = 20 * time.Second
	client, err := rest.HTTPClientFor(config)
	if err != nil {
		return nil, err
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Kubernetes{baseURL: strings.TrimRight(config.Host, "/"), client: client}, nil
}

func (k *Kubernetes) GetJSON(ctx context.Context, path string, out any) error {
	_, err := k.request(ctx, http.MethodGet, path, nil, out)
	return err
}

func (k *Kubernetes) CreateJSON(ctx context.Context, path string, body, out any) error {
	_, err := k.request(ctx, http.MethodPost, path, body, out)
	return err
}

func (k *Kubernetes) DeleteJSON(ctx context.Context, path string, body any) error {
	_, err := k.request(ctx, http.MethodDelete, path, body, nil)
	return err
}

type kubernetesStatusError struct {
	method string
	status int
}

func (e *kubernetesStatusError) Error() string {
	return fmt.Sprintf("Kubernetes %s failed: status=%d", e.method, e.status)
}

func (k *Kubernetes) IsNotFound(err error) bool {
	var status *kubernetesStatusError
	return errors.As(err, &status) && status.status == http.StatusNotFound
}

func (k *Kubernetes) CloseIdleConnections() {
	utilnet.CloseIdleConnectionsFor(k.client.Transport)
}

func (k *Kubernetes) Get(ctx context.Context, namespace, name string) (coordinationv1.Lease, bool, error) {
	var lease coordinationv1.Lease
	status, err := k.request(ctx, http.MethodGet, backupLeasePath(namespace, name), nil, &lease)
	if status == http.StatusNotFound {
		return lease, false, nil
	}
	return lease, err == nil, err
}

func (k *Kubernetes) Create(ctx context.Context, namespace string, lease coordinationv1.Lease) error {
	status, err := k.request(ctx, http.MethodPost, backupLeasePath(namespace, ""), lease, nil)
	if status == http.StatusConflict {
		return kubelease.ErrConflict
	}
	return err
}

func (k *Kubernetes) Update(ctx context.Context, namespace string, lease coordinationv1.Lease) error {
	status, err := k.request(ctx, http.MethodPut, backupLeasePath(namespace, lease.Name), lease, nil)
	switch status {
	case http.StatusConflict:
		return kubelease.ErrConflict
	case http.StatusNotFound:
		return kubelease.ErrNotFound
	default:
		return err
	}
}

func backupLeasePath(namespace, name string) string {
	path := "/apis/coordination.k8s.io/v1/namespaces/" + url.PathEscape(namespace) + "/leases"
	if name != "" {
		path += "/" + url.PathEscape(name)
	}
	return path
}

func (k *Kubernetes) request(ctx context.Context, method, path string, body, out any) (int, error) {
	var input io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return 0, err
		}
		input = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, k.baseURL+path, input)
	if err != nil {
		return 0, err
	}
	request.Header.Set("Accept", "application/json")
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := k.client.Do(request)
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return response.StatusCode, &kubernetesStatusError{method: method, status: response.StatusCode}
	}
	if out == nil {
		_, err = io.Copy(io.Discard, io.LimitReader(response.Body, 64<<10))
	} else {
		err = json.NewDecoder(io.LimitReader(response.Body, 32<<20)).Decode(out)
	}
	return response.StatusCode, err
}
