package edgecontrol

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformcontrol"
	"fugue/internal/trafficbinding"
)

const (
	RouteIntentPathV1           = "/v1/edge/route-intents"
	RouteIntentGenerationHeader = "X-Fugue-Route-Intent-Generation"
	routeIntentIssuerSchemaV1   = "edge-route-intent-issuer/v1"
	maxRouteIntentIssuerBytes   = 64 << 10
	maxRouteIntentCABytes       = 1 << 20
	maxRouteIntentResponseBytes = 16 << 20
	defaultRouteIntentTimeout   = 10 * time.Second
	defaultRouteIntentDialTime  = 5 * time.Second
)

var routeIntentServerNamePattern = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)+$`)

var (
	ErrRouteIntentCredential     = errors.New("edge-control RouteIntent credential rejected")
	ErrRouteIntentUnauthorized   = errors.New("edge-control RouteIntent request unauthorized")
	ErrRouteIntentVersionBinding = errors.New("edge-control RouteIntent version binding rejected")
	ErrRouteIntentFetch          = errors.New("edge-control RouteIntent fetch failed")
)

type RouteIntentSource interface {
	FetchRouteIntents(context.Context) (model.EdgeRouteIntentSnapshot, error)
}

type RouteIntentClientConfig struct {
	Dispatch       *GroupDispatch
	ScopeKey       string
	EdgeGroupID    string
	Endpoint       string
	IssuerFile     string
	PodTokenFile   string
	IdentityNodeID string
	CAFile         string
	ServerName     string
	BootstrapIP    string
	Now            func() time.Time
}

// RouteIntentClient uses only its explicitly projected CA and fixed DNS name
// over TLS 1.3/HTTP 1.1, without environment proxies or redirects. It reads a
// short-lived component identity from a private file for every request, then
// binds the response body to the exact v1 path, schema, generation header,
// and strong ETag.
type cachedPodCredential struct {
	podTokenHash [32]byte
	token        string
	expiresAt    time.Time
}

type cachedRouteIntentSnapshot struct {
	generation string
	payload    []byte
}

type RouteIntentClient struct {
	dispatch     *GroupDispatch
	scopeKey     string
	groupID      string
	endpoint     *url.URL
	issuerFile   string
	podTokenFile string
	nodeID       string
	client       *http.Client
	now          func() time.Time

	mu             sync.Mutex
	cachedCred     cachedPodCredential
	cachedSnapshot cachedRouteIntentSnapshot
}

func NewRouteIntentClient(config RouteIntentClientConfig) (*RouteIntentClient, error) {
	if err := ValidateRouteIntentClientConfig(config); err != nil {
		return nil, err
	}
	endpoint, err := url.Parse(strings.TrimSpace(config.Endpoint))
	if err != nil {
		return nil, errors.New("edge-control RouteIntent endpoint could not be parsed")
	}
	issuerFile := strings.TrimSpace(config.IssuerFile)
	roots, err := loadRouteIntentCAPool(strings.TrimSpace(config.CAFile))
	if err != nil {
		return nil, err
	}
	tlsConfig := &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    roots,
		ServerName: strings.TrimSpace(config.ServerName),
		NextProtos: []string{"http/1.1"},
	}
	dialer := &net.Dialer{Timeout: defaultRouteIntentDialTime, KeepAlive: 30 * time.Second}
	dialContext := dialer.DialContext
	if config.BootstrapIP != "" {
		port := endpoint.Port()
		if port == "" {
			port = "443"
		}
		logical := net.JoinHostPort(endpoint.Hostname(), port)
		literal := net.JoinHostPort(config.BootstrapIP, port)
		dialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			if network != "tcp" || address != logical {
				return nil, errors.New("RouteIntent dial does not match the configured TLS authority")
			}
			return dialer.DialContext(ctx, network, literal)
		}
	}
	transport := &http.Transport{
		Proxy:                 nil,
		DialContext:           dialContext,
		ForceAttemptHTTP2:     false,
		TLSClientConfig:       tlsConfig,
		TLSHandshakeTimeout:   defaultRouteIntentDialTime,
		ResponseHeaderTimeout: defaultRouteIntentTimeout,
		IdleConnTimeout:       30 * time.Second,
		MaxIdleConns:          2,
		MaxIdleConnsPerHost:   2,
		TLSNextProto:          map[string]func(string, *tls.Conn) http.RoundTripper{},
	}
	client := &http.Client{Timeout: defaultRouteIntentTimeout, Transport: transport}
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return errors.New("edge-control RouteIntent redirect rejected")
	}
	now := func() time.Time { return time.Now().UTC() }
	if config.Now != nil {
		now = func() time.Time { return config.Now().UTC() }
	}
	return &RouteIntentClient{dispatch: config.Dispatch, scopeKey: platformcontrol.ConfiguredConsumerScope(config.ScopeKey), endpoint: endpoint, groupID: config.EdgeGroupID, issuerFile: issuerFile, podTokenFile: config.PodTokenFile, nodeID: strings.TrimSpace(config.IdentityNodeID), client: client, now: now}, nil
}

// ValidateRouteIntentClientConfig validates immutable names and paths without
// reading credentials. NewRouteIntentClient additionally loads and validates
// the explicit private CA at process startup.
func ValidateRouteIntentClientConfig(config RouteIntentClientConfig) error {
	if config.BootstrapIP != "" {
		ip, err := netip.ParseAddr(config.BootstrapIP)
		if err != nil || !ip.IsGlobalUnicast() || ip.Is4In6() || ip.Zone() != "" || ip.String() != config.BootstrapIP {
			return errors.New("edge-control RouteIntent bootstrap requires a canonical literal IP")
		}
	}
	if err := platformcontrol.ValidateConsumerScope(config.ScopeKey, config.EdgeGroupID); err != nil {
		return err
	}
	if platformcontrol.ConfiguredConsumerScope(config.ScopeKey) != "global" && config.PodTokenFile == "" {
		return errors.New("independent publication requires Pod-bound identity")
	}
	if config.EdgeGroupID != "" && (len(config.EdgeGroupID) > 128 || !edgeGroupIDPattern.MatchString(config.EdgeGroupID)) {
		return errors.New("edge-control route source requires a canonical group")
	}
	endpoint, err := url.Parse(strings.TrimSpace(config.Endpoint))
	if err != nil || endpoint.Scheme != "https" || endpoint.Host == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" || endpoint.Opaque != "" || endpoint.EscapedPath() != RouteIntentPathV1 {
		return errors.New("edge-control RouteIntent endpoint must be exact HTTPS /v1/edge/route-intents without userinfo, query, or fragment")
	}
	if endpoint.Hostname() == "" || endpoint.Hostname() != strings.ToLower(endpoint.Hostname()) {
		return errors.New("edge-control RouteIntent endpoint host must be canonical lowercase")
	}
	if port := endpoint.Port(); port != "" {
		parsed, err := strconv.Atoi(port)
		if err != nil || parsed < 1 || parsed > 65535 {
			return errors.New("edge-control RouteIntent endpoint port is invalid")
		}
	}
	issuerFile := strings.TrimSpace(config.IssuerFile)
	credentialFile := issuerFile
	if config.PodTokenFile != "" {
		if issuerFile != "" || platformcontrol.ConsumerAuthorityID(config.EdgeGroupID) != config.EdgeGroupID || config.EdgeGroupID == "" {
			return errors.New("bound Pod exchange requires one explicit neutral authority and no issuer key")
		}
		credentialFile = config.PodTokenFile
	}
	if credentialFile == "" || !filepath.IsAbs(credentialFile) || filepath.Clean(credentialFile) != credentialFile {
		return errors.New("edge-control RouteIntent credential file must be an absolute normalized path")
	}
	caFile := strings.TrimSpace(config.CAFile)
	if caFile == "" || !filepath.IsAbs(caFile) || filepath.Clean(caFile) != caFile || caFile == credentialFile {
		return errors.New("edge-control RouteIntent CA file must be a distinct absolute normalized path")
	}
	nodeID := strings.TrimSpace(config.IdentityNodeID)
	if nodeID == "" || nodeID != strings.ToLower(nodeID) || !regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,127}$`).MatchString(nodeID) {
		return errors.New("edge-control RouteIntent identity node id is invalid")
	}
	serverName := strings.TrimSpace(config.ServerName)
	if len(serverName) > 253 || serverName != strings.ToLower(serverName) || !routeIntentServerNamePattern.MatchString(serverName) || net.ParseIP(serverName) != nil {
		return errors.New("edge-control RouteIntent server name must be an exact canonical DNS name")
	}
	if endpoint.Hostname() != serverName {
		return errors.New("edge-control RouteIntent endpoint host must exactly match the TLS server name")
	}
	return nil
}

func loadRouteIntentCAPool(path string) (*x509.CertPool, error) {
	data, err := readPrivateProjectedFile(path, maxRouteIntentCABytes)
	if err != nil {
		return nil, errors.New("edge-control RouteIntent CA bundle rejected")
	}
	pool := x509.NewCertPool()
	remaining := bytes.TrimSpace(data)
	certificates := 0
	for len(remaining) > 0 {
		if !bytes.HasPrefix(remaining, []byte("-----BEGIN CERTIFICATE-----")) {
			return nil, errors.New("edge-control RouteIntent CA bundle rejected")
		}
		block, rest := pem.Decode(remaining)
		if block == nil || block.Type != "CERTIFICATE" || len(block.Headers) != 0 {
			return nil, errors.New("edge-control RouteIntent CA bundle rejected")
		}
		certificate, err := x509.ParseCertificate(block.Bytes)
		if err != nil || !certificate.BasicConstraintsValid || !certificate.IsCA || certificate.KeyUsage&x509.KeyUsageCertSign == 0 {
			return nil, errors.New("edge-control RouteIntent CA bundle rejected")
		}
		pool.AddCert(certificate)
		certificates++
		remaining = bytes.TrimSpace(rest)
	}
	if certificates == 0 {
		return nil, errors.New("edge-control RouteIntent CA bundle rejected")
	}
	return pool, nil
}

func (client *RouteIntentClient) FetchRouteIntents(ctx context.Context) (model.EdgeRouteIntentSnapshot, error) {
	if client == nil || client.endpoint == nil || client.client == nil || client.now == nil {
		return model.EdgeRouteIntentSnapshot{}, ErrRouteIntentFetch
	}
	if ctx == nil {
		return model.EdgeRouteIntentSnapshot{}, fmt.Errorf("%w: context is nil", ErrRouteIntentFetch)
	}
	snapshot, usedCachedCred, err := client.fetchRouteIntentsAttempt(ctx, false)
	if errors.Is(err, ErrRouteIntentUnauthorized) && usedCachedCred {
		client.clearCachedPodCredential()
		snapshot, _, err = client.fetchRouteIntentsAttempt(ctx, true)
	}
	return snapshot, err
}

func (client *RouteIntentClient) fetchRouteIntentsAttempt(ctx context.Context, forceRefresh bool) (model.EdgeRouteIntentSnapshot, bool, error) {
	var token string
	var usedCachedCred bool
	var err error
	if client.podTokenFile != "" {
		token, usedCachedCred, err = client.acquirePodCredential(ctx, forceRefresh)
	} else {
		token, err = client.readBoundCredential(client.now())
	}
	if err != nil {
		return model.EdgeRouteIntentSnapshot{}, false, err
	}
	endpoint := *client.endpoint
	if client.groupID != "" {
		query := endpoint.Query()
		query.Set("edge_group_id", client.groupID)
		endpoint.RawQuery = query.Encode()
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return model.EdgeRouteIntentSnapshot{}, usedCachedCred, fmt.Errorf("%w: construct request", ErrRouteIntentFetch)
	}
	request.Header.Set("Accept", "application/json")
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("User-Agent", "fugue-edge-control/route-intent-v1")
	client.mu.Lock()
	cached := client.cachedSnapshot
	client.mu.Unlock()
	if cached.generation != "" && len(cached.payload) > 0 {
		request.Header.Set("If-None-Match", strconv.Quote(cached.generation))
	}
	response, err := client.client.Do(request)
	if err != nil {
		if response != nil && response.Body != nil {
			_ = response.Body.Close()
		}
		return model.EdgeRouteIntentSnapshot{}, usedCachedCred, fmt.Errorf("%w: transport", ErrRouteIntentFetch)
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden {
		return model.EdgeRouteIntentSnapshot{}, usedCachedCred, ErrRouteIntentUnauthorized
	}
	if response.StatusCode == http.StatusNotModified {
		if cached.generation == "" || len(cached.payload) == 0 ||
			strings.TrimSpace(response.Header.Get(RouteIntentGenerationHeader)) != cached.generation ||
			response.Header.Get("ETag") != strconv.Quote(cached.generation) {
			return model.EdgeRouteIntentSnapshot{}, usedCachedCred, fmt.Errorf("%w: 304 generation or ETag", ErrRouteIntentVersionBinding)
		}
		var snapshot model.EdgeRouteIntentSnapshot
		if err := json.Unmarshal(cached.payload, &snapshot); err != nil {
			return model.EdgeRouteIntentSnapshot{}, usedCachedCred, fmt.Errorf("%w: cached snapshot decode", ErrRouteIntentVersionBinding)
		}
		if client.dispatch != nil && globalGray(snapshot.TrafficRelease) {
			return model.EdgeRouteIntentSnapshot{}, usedCachedCred, ErrRouteIntentVersionBinding
		}
		return snapshot, usedCachedCred, nil
	}
	if response.StatusCode != http.StatusOK {
		return model.EdgeRouteIntentSnapshot{}, usedCachedCred, fmt.Errorf("%w: status %d", ErrRouteIntentFetch, response.StatusCode)
	}
	mediaType, _, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return model.EdgeRouteIntentSnapshot{}, usedCachedCred, fmt.Errorf("%w: content type", ErrRouteIntentVersionBinding)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxRouteIntentResponseBytes+1))
	if err != nil {
		return model.EdgeRouteIntentSnapshot{}, usedCachedCred, fmt.Errorf("%w: read body", ErrRouteIntentFetch)
	}
	if len(body) == 0 || len(body) > maxRouteIntentResponseBytes {
		return model.EdgeRouteIntentSnapshot{}, usedCachedCred, fmt.Errorf("%w: response size", ErrRouteIntentVersionBinding)
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	var snapshot model.EdgeRouteIntentSnapshot
	if err := decoder.Decode(&snapshot); err != nil {
		return model.EdgeRouteIntentSnapshot{}, usedCachedCred, fmt.Errorf("%w: decode v1 body", ErrRouteIntentVersionBinding)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return model.EdgeRouteIntentSnapshot{}, usedCachedCred, fmt.Errorf("%w: trailing body", ErrRouteIntentVersionBinding)
	}
	if err := validateRouteIntentSnapshot(snapshot); err != nil {
		return model.EdgeRouteIntentSnapshot{}, usedCachedCred, fmt.Errorf("%w: schema", ErrRouteIntentVersionBinding)
	}
	if client.podTokenFile != "" && snapshot.TrafficRelease == nil {
		return model.EdgeRouteIntentSnapshot{}, usedCachedCred, fmt.Errorf("%w: neutral authority requires a traffic release", ErrRouteIntentVersionBinding)
	}
	if snapshot.TrafficRelease != nil {
		if snapshot.TrafficRelease.ScopeKey != client.scopeKey {
			return model.EdgeRouteIntentSnapshot{}, usedCachedCred, ErrRouteIntentVersionBinding
		}
		if err := trafficbinding.ValidateGroup(snapshot.TrafficRelease, client.groupID, true); err != nil {
			return model.EdgeRouteIntentSnapshot{}, usedCachedCred, fmt.Errorf("%w: traffic release group", ErrRouteIntentVersionBinding)
		}
	}
	generation := strings.TrimSpace(snapshot.Generation)
	if strings.TrimSpace(response.Header.Get(RouteIntentGenerationHeader)) != generation || response.Header.Get("ETag") != strconv.Quote(generation) {
		return model.EdgeRouteIntentSnapshot{}, usedCachedCred, fmt.Errorf("%w: generation or ETag", ErrRouteIntentVersionBinding)
	}
	if err := client.dispatch.observe(ctx, client.groupID, snapshot.TrafficRelease, response.Header, client.now()); err != nil {
		return model.EdgeRouteIntentSnapshot{}, usedCachedCred, err
	}
	client.mu.Lock()
	client.cachedSnapshot = cachedRouteIntentSnapshot{
		generation: generation,
		payload:    append([]byte(nil), body...),
	}
	client.mu.Unlock()
	return snapshot, usedCachedCred, nil
}

func (client *RouteIntentClient) readBoundCredential(now time.Time) (string, error) {
	data, err := readPrivateProjectedFile(client.issuerFile, maxRouteIntentIssuerBytes)
	if err != nil {
		return "", ErrRouteIntentCredential
	}
	defer zeroBytes(data)
	var issuer struct {
		Schema     string `json:"schema"`
		Generation uint64 `json:"generation"`
		KeyID      string `json:"key_id"`
		Key        string `json:"key"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&issuer); err != nil {
		return "", ErrRouteIntentCredential
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) || issuer.Schema != routeIntentIssuerSchemaV1 || issuer.Generation == 0 ||
		strings.TrimSpace(issuer.KeyID) == "" || strings.ContainsAny(issuer.KeyID, "\r\n\t ") || len(strings.TrimSpace(issuer.Key)) < 32 {
		return "", ErrRouteIntentCredential
	}
	keyring := platformcontrol.DerivePlatformComponentIdentityKeyring(issuer.Key, issuer.KeyID, "", "", nil)
	issuer.Key = ""
	token, err := platformcontrol.IssuePlatformComponentIdentity(keyring, platformcontrol.PlatformComponentIdentityClaims{
		CredentialID: "edge-control-route-intent-reader", Component: model.PlatformConsumerComponentEdgeControl,
		NodeID: client.nodeID, ScopeKey: "global", ArtifactKinds: []string{model.PlatformArtifactKindEdgeRouteIntent},
	}, now.UTC(), 2*time.Minute)
	if err != nil {
		return "", ErrRouteIntentCredential
	}
	return token, nil
}

func RouteIntentFailureCode(err error) string {
	switch {
	case errors.Is(err, ErrRouteIntentCredential):
		return "credential_rejected"
	case errors.Is(err, ErrRouteIntentUnauthorized):
		return "unauthorized"
	case errors.Is(err, ErrRouteIntentVersionBinding):
		return "version_binding_rejected"
	case errors.Is(err, ErrRouteIntentFetch):
		return "fetch_failed"
	case err != nil:
		return "runtime_failed"
	default:
		return ""
	}
}
