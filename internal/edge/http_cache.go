package edge

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"fugue/internal/model"
)

const (
	edgeCacheStatusHit         = "hit"
	edgeCacheStatusMiss        = "miss"
	edgeCacheStatusBypass      = "bypass"
	edgeCacheStatusStale       = "stale"
	edgeCacheStatusRevalidated = "revalidated"
	edgeCacheStatusError       = "error"
)

const (
	edgeCacheWarmupHeader          = "X-Fugue-Cache-Warmup"
	edgeCacheWarmupDiscoveryHeader = "X-Fugue-Cache-Warmup-Discovery"
	edgeCacheWarmupIDHeader        = "X-Fugue-Cache-Warmup-Id"
	edgeCacheWarmupSourceHeader    = "X-Fugue-Cache-Warmup-Source"
	edgeHealthProbeHeader          = "X-Fugue-Health-Probe"
	edgeHealthProbeIDHeader        = "X-Fugue-Health-Probe-Id"
	edgeHealthProbeSourceHeader    = "X-Fugue-Health-Probe-Source"
	edgeHealthProbeTargetIPHeader  = "X-Fugue-Health-Probe-Target-IP"
	edgeHealthProbeReachedHeader   = "X-Fugue-Health-Probe-Reached-App"
)

var nextDocumentVaryAllowlist = []string{
	"Accept-Encoding",
	"RSC",
	"Next-Router-State-Tree",
	"Next-Router-Prefetch",
	"Next-Router-Segment-Prefetch",
}

var nextDocumentVariantRequestHeaders = []string{
	"RSC",
	"Next-Router-State-Tree",
	"Next-Router-Prefetch",
	"Next-Router-Segment-Prefetch",
}

type edgeHTTPCacheDecision struct {
	ReleaseAsset       bool
	Enabled            bool
	Policy             model.CachePolicy
	PolicyID           string
	Namespace          string
	Key                string
	KeyHash            string
	AssetClass         string
	Status             string
	Reason             string
	TTL                time.Duration
	Cacheable          bool
	OriginContentType  string
	OriginCacheControl string
	OriginVary         []string
	OriginSetCookie    bool
}

type edgeHTTPCacheEntry struct {
	Version    int         `json:"version"`
	StoredAt   time.Time   `json:"stored_at"`
	ExpiresAt  time.Time   `json:"expires_at"`
	StaleUntil time.Time   `json:"stale_until"`
	Namespace  string      `json:"namespace"`
	Key        string      `json:"key"`
	PolicyID   string      `json:"policy_id"`
	StatusCode int         `json:"status_code"`
	Header     http.Header `json:"header"`
	Body       []byte      `json:"body,omitempty"`
	BodySize   int64       `json:"body_size,omitempty"`
	AssetClass string      `json:"asset_class,omitempty"`
}

type edgeHTTPCacheCapture struct {
	http.ResponseWriter
	statusCode int
	header     http.Header
	body       []byte
	bodySize   int64
	maxBytes   int64
	overflow   bool
}

func newEdgeHTTPCacheCapture(w http.ResponseWriter, maxBytes int64) *edgeHTTPCacheCapture {
	return &edgeHTTPCacheCapture{ResponseWriter: w, maxBytes: maxBytes}
}

func (w *edgeHTTPCacheCapture) Header() http.Header {
	return w.ResponseWriter.Header()
}

func (w *edgeHTTPCacheCapture) WriteHeader(statusCode int) {
	if w.statusCode != 0 {
		return
	}
	// Informational responses are forwarded without committing final state.
	// 101 is terminal because it upgrades the connection.
	if statusCode >= 100 && statusCode < 200 && statusCode != http.StatusSwitchingProtocols {
		w.ResponseWriter.WriteHeader(statusCode)
		return
	}

	w.statusCode = statusCode
	w.header = cloneHTTPHeader(w.ResponseWriter.Header())
	w.ResponseWriter.WriteHeader(statusCode)
}

func (w *edgeHTTPCacheCapture) Write(data []byte) (int, error) {
	if w.statusCode == 0 {
		w.WriteHeader(http.StatusOK)
	}
	if w.maxBytes <= 0 || !w.overflow {
		remaining := w.maxBytes - int64(len(w.body))
		if w.maxBytes <= 0 || remaining > 0 {
			chunk := data
			if w.maxBytes > 0 && int64(len(chunk)) > remaining {
				chunk = chunk[:remaining]
				w.overflow = true
			}
			w.body = append(w.body, chunk...)
		} else {
			w.overflow = true
		}
	}
	w.bodySize += int64(len(data))
	return w.ResponseWriter.Write(data)
}

func (w *edgeHTTPCacheCapture) Flush() {
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

func (w *edgeHTTPCacheCapture) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	hijacker, ok := w.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, fmt.Errorf("response writer does not support hijacking")
	}
	return hijacker.Hijack()
}

func (s *Service) edgeCacheDecision(r *http.Request, route model.EdgeRouteBinding) edgeHTTPCacheDecision {
	return s.edgeCacheDecisionForSelection(r, route, "")
}

func (s *Service) edgeCacheDecisionForSelection(r *http.Request, route model.EdgeRouteBinding, decisionPin string) edgeHTTPCacheDecision {
	decision := edgeHTTPCacheDecision{
		Status:     edgeCacheStatusBypass,
		Reason:     "no cache policy",
		AssetClass: edgeAssetClassForRequest(r),
	}
	if r == nil || !strings.EqualFold(r.Method, http.MethodGet) && !strings.EqualFold(r.Method, http.MethodHead) {
		decision.Reason = "method not cacheable"
		return decision
	}
	if strings.TrimSpace(r.Header.Get(edgeCacheWarmupDiscoveryHeader)) != "" {
		decision.Reason = "warmup discovery request"
		return decision
	}
	if edgeRequestIsWebSocket(r) || edgeRequestWantsSSE(r) || edgeRequestHasUpload(r) {
		decision.Reason = "streaming or upload request"
		return decision
	}
	if strings.TrimSpace(r.Header.Get("Authorization")) != "" {
		decision.Reason = "authorization present"
		return decision
	}
	if len(route.Upstreams) != 0 {
		if !cacheableReleaseAsset(r, route) {
			decision.Reason = "release request is not an anonymous immutable asset"
			return decision
		}
		decision.ReleaseAsset = true
	}
	policies := s.edgeCachePoliciesForRoute(route)
	if len(policies) == 0 {
		decision.Reason = "route has no cache policy"
		return decision
	}
	if strings.TrimSpace(s.Config.AssetCachePath) == "" {
		decision.Reason = "asset cache path not configured"
		return decision
	}
	for _, policy := range policies {
		if decision.ReleaseAsset && policy.Kind != model.CachePolicyKindStaticAssets {
			continue
		}
		if strings.TrimSpace(policy.ID) == "" {
			continue
		}
		if !edgeCachePolicyMatchesPath(policy, r.URL.Path) {
			if decision.Reason == "no cache policy" {
				decision.Reason = "path not covered by cache policy"
			}
			continue
		}
		if len(policy.MethodAllowlist) > 0 && !stringSliceContainsFold(policy.MethodAllowlist, r.Method) {
			decision.Reason = "method not allowed by cache policy"
			continue
		}
		if strings.EqualFold(strings.TrimSpace(policy.Kind), model.CachePolicyKindHTMLDocuments) && edgeRequestIsNextDocumentVariant(r) {
			decision.Reason = "next document variant request"
			continue
		}
		if strings.TrimSpace(r.Header.Get("Authorization")) != "" && policy.BypassOnAuthorization {
			decision.Reason = "authorization present"
			continue
		}
		if policy.BypassOnCookie && strings.TrimSpace(r.Header.Get("Cookie")) != "" {
			decision.Reason = "cookie present"
			continue
		}
		decision.Enabled = true
		if decision.ReleaseAsset {
			// A release may have a shorter freshness lifetime than the edge policy.
			policy.StaleWhileRevalidateSeconds = 0
		}
		decision.Policy = policy
		decision.PolicyID = strings.TrimSpace(policy.ID)
		decision.Namespace = edgeCacheNamespace(route)
		if decisionPin != "" {
			decision.Namespace += "_host_" + strings.TrimPrefix(decisionPin, "sha256:")
		}
		decision.Key = edgeCacheKey(r, decision.Namespace, decision.PolicyID)
		sum := sha256.Sum256([]byte(decision.Key))
		decision.KeyHash = hex.EncodeToString(sum[:])
		decision.Cacheable = true
		decision.Status = edgeCacheStatusMiss
		decision.Reason = "cacheable edge response"
		if ttl := time.Duration(policy.TTLSeconds) * time.Second; ttl > 0 {
			decision.TTL = ttl
		} else {
			decision.TTL = 24 * time.Hour
		}
		return decision
	}
	return decision
}

func (s *Service) edgeCachePoliciesForRoute(route model.EdgeRouteBinding) []model.CachePolicy {
	policyID := strings.TrimSpace(route.CachePolicyID)
	if policyID == "" {
		return nil
	}
	bundle, ok := s.Bundle()
	if !ok {
		return nil
	}
	policies := make([]model.CachePolicy, 0, len(bundle.CachePolicies))
	var routePolicy model.CachePolicy
	for _, policy := range bundle.CachePolicies {
		if strings.EqualFold(strings.TrimSpace(policy.ID), policyID) {
			policies = append(policies, policy)
			routePolicy = policy
			break
		}
	}
	if strings.TrimSpace(routePolicy.ID) == "" || !strings.EqualFold(strings.TrimSpace(routePolicy.Kind), model.CachePolicyKindStaticAssets) {
		return policies
	}
	for _, policy := range bundle.CachePolicies {
		if strings.EqualFold(strings.TrimSpace(policy.ID), policyID) {
			continue
		}
		if strings.TrimSpace(policy.ID) == "" || !strings.EqualFold(strings.TrimSpace(policy.Kind), model.CachePolicyKindHTMLDocuments) {
			continue
		}
		policies = append(policies, policy)
	}
	return policies
}

var releaseAssetName = regexp.MustCompile("[.-][a-zA-Z0-9_-]{8,}\\.(js|mjs|css|woff2?|ttf|otf|png|jpe?g|webp|svg|ico)$")

func cacheableReleaseAsset(r *http.Request, route model.EdgeRouteBinding) bool {
	// Streaming is a route capability. The caller excludes individual upgrades,
	// event streams and uploads, and the response must be a fresh static asset.
	if len(route.Upstreams) != 1 || r.URL == nil || r.URL.RawPath != "" || r.URL.RawQuery != "" || edgeRequestIsNextDocumentVariant(r) {
		return false
	}
	up := route.Upstreams[0]
	if up.Role != model.AppReleaseRoleStable || up.Weight != 100 || up.Status != model.EdgeRouteStatusActive || strings.TrimSpace(up.ReleaseID) == "" || up.UpstreamURL == "" || up.UpstreamURL != route.UpstreamURL {
		return false
	}
	if strings.TrimSpace(route.DeploymentGeneration) == "" || (up.DeploymentGeneration != "" && route.DeploymentGeneration != up.DeploymentGeneration) {
		return false
	}
	for _, name := range []string{"Cookie", "Authorization", "X-API-Key", "Proxy-Authorization", "X-Fugue-Release-Stickiness", edgeHealthProbeHeader, "X-Fugue-Route-Probe", "X-Fugue-Route-Probe-Nonce",
		"Range", "If-Range", "If-Match", "If-None-Match", "If-Modified-Since", "If-Unmodified-Since", "Cache-Control", "Pragma"} {
		if len(r.Header.Values(name)) != 0 {
			return false
		}
	}
	path := r.URL.Path
	if !(strings.HasPrefix(path, "/assets/") || strings.HasPrefix(path, "/static/") || strings.HasPrefix(path, "/_next/static/")) || filepath.Clean(path) != path {
		return false
	}
	return releaseAssetName.MatchString(filepath.Base(path))
}

func edgeCacheNamespace(route model.EdgeRouteBinding) string {
	if len(route.Upstreams) == 1 {
		parts := []string{route.TenantID, route.AppID, route.Hostname, route.PathPrefix, route.CacheNamespace, route.DeploymentGeneration, route.Upstreams[0].ReleaseID, route.RuntimeID, route.UpstreamURL}
		return fmt.Sprintf("release_%x", sha256.Sum256([]byte(strings.Join(parts, "\x00"))))
	}
	namespace := strings.TrimSpace(route.CacheNamespace)
	if namespace != "" {
		return namespace
	}
	namespace = strings.TrimSpace(route.AppID)
	if namespace == "" {
		return "global"
	}
	if gen := strings.TrimSpace(route.DeploymentGeneration); gen != "" {
		return namespace + "_" + gen
	}
	return namespace
}

func edgeCacheKey(r *http.Request, namespace, policyID string) string {
	parts := []string{
		strings.ToLower(strings.TrimSpace(namespace)),
		strings.ToLower(strings.TrimSpace(policyID)),
		strings.ToUpper(strings.TrimSpace(r.Method)),
		edgeCacheScheme(r),
		strings.ToLower(strings.TrimSpace(firstNonEmptyHeader(r, "X-Forwarded-Host", r.Host))),
		edgeCacheNormalizePath(r.URL.Path),
		edgeCacheNormalizeQuery(r.URL.Query()),
		strings.Join(r.Header.Values("Accept-Encoding"), "\n"),
	}
	return strings.Join(parts, "\x00")
}

func edgeCacheScheme(r *http.Request) string {
	if r == nil {
		return "http"
	}
	if scheme := strings.ToLower(strings.TrimSpace(r.Header.Get("X-Forwarded-Proto"))); scheme != "" {
		return scheme
	}
	if r.TLS != nil {
		return "https"
	}
	return "http"
}

func edgeCacheNormalizePath(path string) string {
	path = strings.TrimSpace(path)
	if path == "" {
		return "/"
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	return path
}

func edgeCacheNormalizeQuery(values url.Values) string {
	if len(values) == 0 {
		return ""
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		cloned := append([]string(nil), values[key]...)
		sort.Strings(cloned)
		for _, value := range cloned {
			parts = append(parts, url.QueryEscape(key)+"="+url.QueryEscape(value))
		}
	}
	return strings.Join(parts, "&")
}

func edgeCachePathMatches(patterns []string, path string) bool {
	path = edgeCacheNormalizePath(path)
	if len(patterns) == 0 {
		return false
	}
	for _, pattern := range patterns {
		pattern = strings.TrimSpace(pattern)
		if pattern == "" {
			continue
		}
		if strings.HasSuffix(pattern, "/*") {
			prefix := strings.TrimSuffix(pattern, "*")
			if strings.HasPrefix(path, prefix) {
				return true
			}
			continue
		}
		if strings.HasPrefix(pattern, "*.") {
			if strings.HasSuffix(strings.ToLower(path), strings.ToLower(strings.TrimPrefix(pattern, "*"))) {
				return true
			}
			continue
		}
		if strings.EqualFold(pattern, path) {
			return true
		}
		if ok, _ := pathMatch(pattern, path); ok {
			return true
		}
	}
	return false
}

func edgeCachePolicyMatchesPath(policy model.CachePolicy, path string) bool {
	if edgeCachePathMatches(policy.PathPatterns, path) {
		return true
	}
	if strings.EqualFold(strings.TrimSpace(policy.Kind), model.CachePolicyKindHTMLDocuments) {
		return edgeCachePathLooksLikeHTMLDocument(path)
	}
	return false
}

func pathMatch(pattern, name string) (bool, error) {
	return filepath.Match(strings.TrimSpace(pattern), strings.TrimSpace(name))
}

func edgeCachePathLooksLikeHTMLDocument(path string) bool {
	path = edgeCacheNormalizePath(path)
	lower := strings.ToLower(path)
	switch {
	case path == "/" || strings.EqualFold(path, "/index.html") || strings.HasSuffix(lower, ".html"):
		return true
	case lower == "/api" || strings.HasPrefix(lower, "/api/"):
		return false
	case lower == "/v1" || strings.HasPrefix(lower, "/v1/"):
		return false
	case lower == "/v2" || strings.HasPrefix(lower, "/v2/"):
		return false
	case lower == "/graphql" || strings.HasPrefix(lower, "/graphql/"):
		return false
	case lower == "/healthz" || lower == "/livez" || lower == "/readyz" || lower == "/metrics":
		return false
	case strings.HasPrefix(lower, "/_next/"):
		return false
	case strings.HasPrefix(lower, "/assets/"), strings.HasPrefix(lower, "/static/"):
		return false
	}
	return filepath.Ext(path) == ""
}

func edgeAssetClassForRequest(r *http.Request) string {
	if r == nil || r.URL == nil {
		return "other"
	}
	path := edgeCacheNormalizePath(r.URL.Path)
	if edgeCachePathLooksLikeHTMLDocument(path) {
		return "html_document"
	}
	switch {
	case strings.HasPrefix(path, "/_next/static/"):
		return "next_static"
	case strings.HasPrefix(path, "/assets/"), strings.HasPrefix(path, "/static/"):
		return "static_asset"
	}
	ext := strings.ToLower(filepath.Ext(path))
	switch ext {
	case ".js", ".css", ".woff", ".woff2", ".ttf", ".otf", ".png", ".jpg", ".jpeg", ".webp", ".svg", ".ico":
		return "static_asset"
	default:
		return "other"
	}
}

func (s *Service) edgeCacheFilePath(decision edgeHTTPCacheDecision) string {
	if !decision.Enabled || strings.TrimSpace(s.Config.AssetCachePath) == "" || strings.TrimSpace(decision.KeyHash) == "" {
		return ""
	}
	return filepath.Join(strings.TrimSpace(s.Config.AssetCachePath), decision.Namespace, decision.KeyHash+".json")
}

func (s *Service) edgeCacheLoad(decision edgeHTTPCacheDecision, flow *edgeFlow) (edgeHTTPCacheEntry, bool) {
	path := s.edgeCacheFilePath(decision)
	if path == "" {
		return edgeHTTPCacheEntry{}, false
	}
	file, err := os.Open(path)
	if err != nil {
		return edgeHTTPCacheEntry{}, false
	}
	defer file.Close()
	stat, err := file.Stat()
	if err != nil || !stat.Mode().IsRegular() || stat.Size() < 1 || stat.Size() > 1<<32 || !flow.reserveCache(2*stat.Size()) {
		return edgeHTTPCacheEntry{}, false
	}
	data := make([]byte, stat.Size())
	_, err = io.ReadFull(file, data)
	if err != nil {
		return edgeHTTPCacheEntry{}, false
	}
	var entry edgeHTTPCacheEntry
	if err := json.Unmarshal(data, &entry); err != nil {
		return edgeHTTPCacheEntry{}, false
	}
	if entry.Version != 1 || entry.Key != decision.Key || strings.TrimSpace(entry.PolicyID) != strings.TrimSpace(decision.PolicyID) {
		return edgeHTTPCacheEntry{}, false
	}
	return entry, true
}

func (s *Service) captureCacheMiss(writer *edgeProxyObservationResponseWriter, decision *edgeHTTPCacheDecision) {
	writer.cacheDecision = decision
	writer.maxBytes = int64(s.Config.AssetCacheMaxBytes)
	if writer.maxBytes <= 0 {
		writer.maxBytes = 32 * 1024 * 1024
	}
}

func (s *Service) edgeCacheStore(decision edgeHTTPCacheDecision, entry edgeHTTPCacheEntry) error {
	path := s.edgeCacheFilePath(decision)
	if path == "" {
		return nil
	}
	entry.Header = cloneHTTPHeader(entry.Header)
	if entry.Header != nil {
		entry.Header.Del("Server-Timing")
		for _, name := range []string{edgeRequestIDHeader, edgeTraceIDHeader, edgeRouteDecisionIDHeader, edgeRouteBundleVersionHeader, edgeControlCandidateRecordHeader, edgeControlReleaseRecordHeader, edgeControlCandidateSlotHeader, "X-Request-Id", "Traceparent", "Tracestate"} {
			entry.Header.Del(name)
		}
	}
	entry.Version = 1
	entry.StoredAt = time.Now().UTC()
	if entry.ExpiresAt.IsZero() {
		entry.ExpiresAt = entry.StoredAt.Add(decision.TTL)
	}
	entry.StaleUntil = entry.ExpiresAt.Add(time.Duration(decision.Policy.StaleWhileRevalidateSeconds) * time.Second)
	entry.Namespace = decision.Namespace
	entry.Key = decision.Key
	entry.PolicyID = decision.PolicyID
	entry.AssetClass = decision.AssetClass
	data, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	return s.storeHTTPCacheFile(path, data)
}

func (d *edgeHTTPCacheDecision) observeOriginResponse(resp *http.Response) {
	if d == nil || resp == nil {
		return
	}
	d.OriginContentType = strings.TrimSpace(resp.Header.Get("Content-Type"))
	d.OriginCacheControl = strings.ToLower(strings.Join(resp.Header.Values("Cache-Control"), ","))
	d.OriginVary = append([]string(nil), resp.Header.Values("Vary")...)
	d.OriginSetCookie = len(resp.Header.Values("Set-Cookie")) > 0
	if d.ReleaseAsset {
		d.TTL = releaseAssetTTL(resp, d.TTL)
		d.Cacheable = d.TTL > 0
	}
}

// An asset-like URL alone cannot establish that the origin permits shared storage.
func releaseAssetTTL(resp *http.Response, limit time.Duration) time.Duration {
	media, _, _ := strings.Cut(strings.ToLower(resp.Header.Get("Content-Type")), ";")
	switch strings.TrimSpace(media) {
	case "application/javascript", "text/javascript", "text/css", "application/font-woff", "application/octet-stream":
	default:
		if !strings.HasPrefix(media, "font/") && !strings.HasPrefix(media, "image/") {
			return 0
		}
	}
	if len(resp.Header.Values("Content-Range")) > 0 || !edgeCacheVaryAllowed(resp.Header.Values("Vary"), []string{"Accept-Encoding"}) {
		return 0
	}
	fresh := false
	for _, directive := range strings.Split(strings.ToLower(strings.Join(resp.Header.Values("Cache-Control"), ",")), ",") {
		key, value, _ := strings.Cut(strings.TrimSpace(directive), "=")
		switch strings.TrimSpace(key) {
		case "private", "no-store", "no-cache":
			return 0
		case "max-age", "s-maxage":
			seconds, err := strconv.ParseUint(strings.TrimSpace(value), 10, 32)
			if err != nil {
				return 0
			}
			limit = min(limit, time.Duration(seconds)*time.Second)
			fresh = true
		}
	}
	if !fresh {
		return 0
	}
	age, ok := edgeResponseAge(resp.Header)
	if !ok {
		return 0
	}
	return limit - age
}

func edgeResponseAge(header http.Header) (time.Duration, bool) {
	values := header.Values("Age")
	if len(values) == 0 {
		return 0, true
	}
	seconds, err := strconv.ParseUint(values[0], 10, 32)
	return time.Duration(seconds) * time.Second, len(values) == 1 && err == nil
}

func (d *edgeHTTPCacheDecision) originResponseAllowsStore(statusCode int) bool {
	if d == nil || !d.Enabled || !d.Cacheable || strings.TrimSpace(d.PolicyID) == "" {
		return false
	}
	if statusCode != http.StatusOK {
		return false
	}
	if len(d.Policy.StatusAllowlist) > 0 && !intSliceContains(d.Policy.StatusAllowlist, statusCode) {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(d.Policy.Kind), model.CachePolicyKindHTMLDocuments) && !edgeCacheContentTypeIsHTML(d.OriginContentType, nil) {
		return false
	}
	if d.OriginSetCookie {
		return false
	}
	if edgeCacheControlDisallowsStore(d.OriginCacheControl) {
		return false
	}
	return edgeCacheVaryAllowed(d.OriginVary, d.Policy.VaryAllowlist)
}

func (s *Service) edgeCacheServeIfFresh(w http.ResponseWriter, decision edgeHTTPCacheDecision, entry edgeHTTPCacheEntry, serverTiming string) (bool, int, string) {
	status := edgeCacheStatusHit
	now := time.Now().UTC()
	if !entry.ExpiresAt.IsZero() && now.After(entry.ExpiresAt) {
		staleWindow := time.Duration(decision.Policy.StaleWhileRevalidateSeconds) * time.Second
		if staleWindow <= 0 || now.After(entry.ExpiresAt.Add(staleWindow)) {
			return false, 0, ""
		}
		status = edgeCacheStatusStale
	}
	if s.edgeCacheServeWithStatus(w, decision, entry, status, serverTiming) {
		return true, entry.StatusCode, status
	}
	return false, 0, ""
}

func (s *Service) edgeCacheServeWithStatus(w http.ResponseWriter, decision edgeHTTPCacheDecision, entry edgeHTTPCacheEntry, cacheStatus, serverTiming string) bool {
	if entry.StatusCode == 0 {
		return false
	}
	headers := cloneHTTPHeader(entry.Header)
	if headers == nil {
		headers = make(http.Header)
	}
	headers.Del("Server-Timing")
	headers.Set("X-Fugue-Cache", cacheStatus)
	if control := strings.TrimSpace(decision.Policy.EdgeCacheControl); control != "" && !decision.ReleaseAsset {
		headers.Set("Cache-Control", control)
	}
	if decision.TTL > 0 {
		age, _ := edgeResponseAge(headers)
		headers.Set("Age", strconv.FormatInt(int64((age+time.Since(entry.StoredAt))/time.Second), 10))
	}
	// The current request already owns its trace and routing headers.
	for name, values := range headers {
		if _, set := w.Header()[name]; !set {
			w.Header()[name] = values
		}
	}
	if strings.TrimSpace(serverTiming) != "" {
		w.Header().Add("Server-Timing", serverTiming)
	}
	w.WriteHeader(entry.StatusCode)
	if len(entry.Body) > 0 {
		_, _ = w.Write(entry.Body)
	}
	return true
}

func (s *Service) edgeCacheShouldStore(decision edgeHTTPCacheDecision, capture *edgeProxyObservationResponseWriter) bool {
	if decision.PolicyID == "" || !decision.Cacheable || capture == nil || capture.overflow {
		return false
	}
	if capture.observation != nil {
		observed := capture.observation.originTraceSnapshot()
		if observed.OriginResponseBodyErrorKind != "" || observed.ResponseWriteErrorKind != "" || observed.ClientCanceled {
			return false
		}
	}
	if capture.statusCode() != http.StatusOK {
		return false
	}
	if len(decision.Policy.StatusAllowlist) > 0 && !intSliceContains(decision.Policy.StatusAllowlist, capture.statusCode()) {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(decision.Policy.Kind), model.CachePolicyKindHTMLDocuments) && !edgeCacheContentTypeIsHTML(decision.OriginContentType, capture.headerSnapshot) {
		return false
	}
	if decision.OriginSetCookie {
		return false
	}
	if edgeCacheControlDisallowsStore(decision.OriginCacheControl) {
		return false
	}
	if !edgeCacheVaryAllowed(decision.OriginVary, decision.Policy.VaryAllowlist) {
		return false
	}
	if capture.headerSnapshot != nil && len(capture.headerSnapshot.Values("Set-Cookie")) > 0 {
		return false
	}
	if capture.headerSnapshot != nil {
		cacheControl := strings.ToLower(strings.Join(capture.headerSnapshot.Values("Cache-Control"), ","))
		if edgeCacheControlDisallowsStore(cacheControl) {
			return false
		}
	}
	return true
}

func edgeCacheContentTypeIsHTML(originContentType string, fallback http.Header) bool {
	contentType := strings.ToLower(strings.TrimSpace(originContentType))
	if contentType == "" && fallback != nil {
		contentType = strings.ToLower(strings.TrimSpace(fallback.Get("Content-Type")))
	}
	return strings.HasPrefix(contentType, "text/html") || strings.HasPrefix(contentType, "application/xhtml+xml")
}

func edgeCacheControlDisallowsStore(cacheControl string) bool {
	cacheControl = strings.ToLower(strings.TrimSpace(cacheControl))
	return strings.Contains(cacheControl, "no-store") || strings.Contains(cacheControl, "private")
}

func edgeRequestIsNextDocumentVariant(r *http.Request) bool {
	if r == nil {
		return false
	}
	for _, name := range nextDocumentVariantRequestHeaders {
		if strings.TrimSpace(r.Header.Get(name)) != "" {
			return true
		}
	}
	return false
}

func edgeCacheVaryAllowed(varyValues, allowlist []string) bool {
	allowed := make(map[string]struct{}, len(allowlist))
	for _, value := range allowlist {
		value = strings.ToLower(strings.TrimSpace(value))
		if value != "" {
			allowed[value] = struct{}{}
		}
	}
	for _, raw := range varyValues {
		for _, part := range strings.Split(raw, ",") {
			value := strings.ToLower(strings.TrimSpace(part))
			if value == "" {
				continue
			}
			if value == "*" {
				return false
			}
			if _, ok := allowed[value]; !ok {
				return false
			}
		}
	}
	return true
}

func cloneHTTPHeader(in http.Header) http.Header {
	if len(in) == 0 {
		return make(http.Header)
	}
	out := make(http.Header, len(in))
	for key, values := range in {
		out[key] = append([]string(nil), values...)
	}
	return out
}

func intSliceContains(values []int, want int) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func stringSliceContainsFold(values []string, want string) bool {
	for _, value := range values {
		if strings.EqualFold(strings.TrimSpace(value), strings.TrimSpace(want)) {
			return true
		}
	}
	return false
}
