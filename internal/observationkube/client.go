// Package observationkube provides bounded JSON GETs for observation adapters.
// Callers build fixed Kubernetes read paths; this is not a general proxy.
package observationkube

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"k8s.io/client-go/rest"
)

type Client struct {
	baseURL string
	client  *http.Client
}

func NewInCluster() (*Client, error) {
	config, err := rest.InClusterConfig()
	if err != nil {
		return nil, errors.New("observation service account unavailable")
	}
	config.Timeout = 5 * time.Second
	client, err := rest.HTTPClientFor(config)
	if err != nil {
		return nil, errors.New("observation transport unavailable")
	}
	return New(config.Host, client), nil
}

func New(baseURL string, client *http.Client) *Client {
	withoutRedirects := *client
	withoutRedirects.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Client{baseURL: baseURL, client: &withoutRedirects}
}

func (c *Client) CloseIdleConnections() { c.client.CloseIdleConnections() }

func (c *Client) Read(ctx context.Context, path string, out any, limit int64, strict bool) error {
	if (!strings.HasPrefix(path, "/api/") && !strings.HasPrefix(path, "/apis/")) || limit <= 0 || limit > 32<<20 {
		return errors.New("invalid observation read")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return errors.New("invalid observation request")
	}
	req.Header.Set("Accept", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		return errors.New("observation transport failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return errors.New("observation read rejected")
	}
	bounded := &io.LimitedReader{R: resp.Body, N: limit + 1}
	decoder := json.NewDecoder(bounded)
	if strict {
		decoder.DisallowUnknownFields()
	}
	if decoder.Decode(out) != nil || decoder.Decode(&struct{}{}) != io.EOF || bounded.N == 0 {
		return errors.New("invalid or over-budget observation response")
	}
	return nil
}
