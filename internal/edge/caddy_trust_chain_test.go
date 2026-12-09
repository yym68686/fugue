package edge

import (
	"encoding/json"
	"log"
	"strings"
	"testing"

	"fugue/internal/config"
	"fugue/internal/testkit"
)

func TestBuildCaddyConfigOverwritesForwardedForAtLoopbackTrustBoundary(t *testing.T) {
	t.Parallel()

	service := NewService(config.EdgeConfig{
		APIURL:               "https://api.example.invalid",
		EdgeToken:            "edge-secret",
		EdgeGroupID:          "edge-group-default",
		CaddyEnabled:         true,
		CaddyAdminURL:        "http://127.0.0.1:2019",
		CaddyListenAddr:      ":18443",
		CaddyProxyListenAddr: "127.0.0.1:7833",
	}, log.New(ioDiscard{}, "", 0))
	configBody, _, err := service.buildCaddyConfig(testBundle("routegen_caddy_xff_clean"))
	mustNoErr(t, err)

	var document map[string]any
	mustNoErr(t, json.Unmarshal(configBody, &document))
	apps := document["apps"].(map[string]any)
	httpApp := apps["http"].(map[string]any)
	servers := httpApp["servers"].(map[string]any)
	server := servers["fugue_edge"].(map[string]any)
	routes := server["routes"].([]any)
	var reverseProxy map[string]any
	for _, route := range routes {
		for _, raw := range route.(map[string]any)["handle"].([]any) {
			handler := raw.(map[string]any)
			if handler["handler"] == "reverse_proxy" {
				testkit.Require(t, reverseProxy == nil, "multiple local Worker connection pools")
				reverseProxy = handler
			}
		}
	}
	testkit.Require(t, reverseProxy != nil, "no local Worker proxy")
	headers := reverseProxy["headers"].(map[string]any)
	requestHeaders := headers["request"].(map[string]any)
	setHeaders := requestHeaders["set"].(map[string]any)
	forwardedFor := setHeaders["X-Forwarded-For"].([]any)
	testkit.Requiref(t, !(len(forwardedFor) != 1 || forwardedFor[0] != "{http.request.remote.host}"), "expected Caddy to replace any client XFF with the connection identity, got %#v", forwardedFor)
	testkit.Requiref(t, !strings.Contains(string(configBody), "{http.request.header.X-Forwarded-For}"), "Caddy config must not copy an untrusted client XFF chain:\n%s", configBody)
}

func TestCaddyProxyListenerRequiresExplicitLoopbackIP(t *testing.T) {
	t.Parallel()

	base := config.EdgeConfig{
		APIURL:          "https://api.example.invalid",
		EdgeToken:       "edge-secret",
		EdgeGroupID:     "edge-group-default",
		CaddyEnabled:    true,
		CaddyAdminURL:   "http://127.0.0.1:2019",
		CaddyListenAddr: ":18443",
	}
	for _, listenAddr := range []string{"127.0.0.1:7833", "[::1]:7833"} {
		cfg := base
		cfg.CaddyProxyListenAddr = listenAddr
		mustNoErr(t, NewService(cfg, log.New(ioDiscard{}, "", 0)).validateConfig())
	}
	for _, listenAddr := range []string{"0.0.0.0:7833", "[::]:7833", ":7833", "10.0.0.8:7833", "localhost:7833"} {
		cfg := base
		cfg.CaddyProxyListenAddr = listenAddr
		err := NewService(cfg, log.New(ioDiscard{}, "", 0)).validateConfig()
		testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "loopback")), "expected non-explicit-loopback listener %q to be rejected, got %v", listenAddr, err)
	}
}
