package releaseguardian

import (
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"fugue/internal/productioncontrol"
	"fugue/internal/releaseguardian/participation"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

func newRegistryRehomePermissionsReader(config *rest.Config, provider productioncontrol.ParticipationKubernetesBinding) (kubernetes.Interface, error) {
	if config == nil || config.Insecure || config.BearerToken == "" || config.BearerTokenFile != "" ||
		config.Username != "" || config.Password != "" || len(config.CertData) != 0 || len(config.KeyData) != 0 ||
		config.CertFile != "" || config.KeyFile != "" || config.ExecProvider != nil || config.AuthProvider != nil ||
		config.Transport != nil || config.WrapTransport != nil || config.Proxy != nil || config.Dial != nil ||
		config.Impersonate.UserName != "" || config.Impersonate.UID != "" || len(config.Impersonate.Groups) != 0 || len(config.Impersonate.Extra) != 0 {
		return nil, errors.New("registry rehome permissions admission requires an independent bearer-token reader")
	}
	cfg, err := participation.BindKubernetesConfig(config, provider)
	if err != nil {
		return nil, err
	}
	origin, err := url.Parse(cfg.Host)
	if err != nil {
		return nil, err
	}
	cfg.Proxy = func(*http.Request) (*url.URL, error) { return nil, nil }
	cfg.Timeout = 3 * time.Second
	// Requests are bounded by the verified companion inventory. Avoid the
	// per-client default limiter throttling a single admission deadline.
	cfg.QPS = -1
	transport, err := rest.TransportFor(cfg)
	if err != nil {
		return nil, err
	}
	return kubernetes.NewForConfigAndClient(cfg, &http.Client{
		Transport: rehomePermissionsReadTransport{origin.Host, transport}, Timeout: cfg.Timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	})
}

type rehomePermissionsReadTransport struct {
	host string
	next http.RoundTripper
}

func (t rehomePermissionsReadTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method != http.MethodGet || r.Body != nil || r.Header.Get("Upgrade") != "" ||
		r.URL.Scheme != "https" || r.URL.Host != t.host || r.URL.User != nil || !rehomePermissionsReadQuery(r.URL.RawQuery) ||
		strings.Contains(r.URL.Path, "/proxy/") || strings.HasSuffix(r.URL.Path, "/proxy") {
		return nil, errors.New("registry rehome permissions reader only permits plain GET to its pinned API")
	}
	return t.next.RoundTrip(r)
}

func rehomePermissionsReadQuery(raw string) bool {
	if raw == "" {
		return true
	}
	// client-go includes the configured HTTP deadline in its request URL.
	// No other parameters are needed for an exact named GET.
	args, err := url.ParseQuery(raw)
	if err != nil || len(args) != 1 || len(args["timeout"]) != 1 {
		return false
	}
	timeout, err := time.ParseDuration(args["timeout"][0])
	return err == nil && timeout > 0 && timeout <= 3*time.Second
}
