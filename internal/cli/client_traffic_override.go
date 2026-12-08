package cli

import (
	"strings"
	"time"

	"fugue/internal/model"
)

type trafficOverridePutRequest struct {
	Answers            []string  `json:"answers"`
	RequiredHostRoutes []string  `json:"required_host_routes"`
	RouteGeneration    string    `json:"route_generation"`
	RouteDigest        string    `json:"route_digest"`
	ExpiresAt          time.Time `json:"expires_at"`
	Reason             string    `json:"reason"`
	ExpectedGeneration uint64    `json:"expected_generation"`
}

func (c *Client) ListTrafficOverrides() ([]model.TrafficOverride, error) {
	return doOpenAPI[[]model.TrafficOverride](c, opAdminListTrafficOverrides, nil)
}

func (c *Client) GetTrafficOverride(hostname string) (model.TrafficOverride, error) {
	return doOpenAPI[model.TrafficOverride](c, opAdminGetTrafficOverride, nil, hostname)
}

func (c *Client) PutTrafficOverride(hostname string, request trafficOverridePutRequest) (model.TrafficOverride, error) {
	return doOpenAPI[model.TrafficOverride](c, opAdminPutTrafficOverride, request, hostname)
}

func (c *Client) RevokeTrafficOverride(hostname, reason string, expectedGeneration uint64) (model.TrafficOverride, error) {
	body := map[string]any{"reason": strings.TrimSpace(reason), "expected_generation": expectedGeneration}
	return doOpenAPI[model.TrafficOverride](c, opAdminRevokeTrafficOverride, body, hostname)
}

func (c *Client) GetTrafficOverrideSigningKey() (model.TrafficOverrideSigningKeyStatus, error) {
	return doOpenAPI[model.TrafficOverrideSigningKeyStatus](c, opAdminGetTrafficOverrideSigningKey, nil)
}

func (c *Client) RotateTrafficOverrideSigningKey(expectedGeneration uint64) (model.TrafficOverrideSigningKeyStatus, error) {
	return doOpenAPI[model.TrafficOverrideSigningKeyStatus](c, opAdminRotateTrafficOverrideSigningKey, map[string]any{"expected_generation": expectedGeneration})
}
