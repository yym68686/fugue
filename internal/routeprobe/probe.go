package routeprobe

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/routeproof"
	"fugue/internal/trafficbinding"
)

// Proof is a newly collected HTTPS observation. ValidUntil is bounded by
// the original serving bundle and the certificate chain, never renewed here.
type Proof struct {
	Kind string `json:"kind,omitempty"`
	// Nonzero only for an explicitly requested retained-LKG observation.
	// ValidUntil then bounds offline observation, not a renewed bundle lease.
	BundleValidUntil         time.Time                    `json:"bundle_valid_until,omitzero"`
	AppTrafficDigest         string                       `json:"app_traffic_digest,omitempty"`
	OriginDispatch           *routeproof.OriginDispatch   `json:"origin_dispatch,omitempty"`
	OriginDispatchCapability string                       `json:"origin_dispatch_capability,omitempty"`
	TrafficRelease           *model.TrafficReleaseBinding `json:"traffic_release,omitempty"`
	Digest                   string                       `json:"digest"`
	Version                  string                       `json:"version"`
	EdgeID                   string                       `json:"edge_id"`
	GroupID                  string                       `json:"group_id"`
	State                    string                       `json:"state,omitempty"`
	ValidUntil               time.Time                    `json:"valid_until"`
	CheckedAt                time.Time                    `json:"checked_at"`
}

// ErrUnavailable means no authenticated response was obtained before the
// transport deadline. Invalid TLS identities, proofs and route exclusions
// deliberately do not use this error.
var ErrUnavailable = errors.New("placement probe transport timed out")

var ErrConnectionUnavailable = errors.New("placement probe connection unavailable")

type retainedLKGContextKey struct{}
type originDispatchKey struct{}

func WithOriginDispatchAuthorization(ctx context.Context, key string) context.Context {
	return context.WithValue(ctx, originDispatchKey{}, key)
}

// WithRetainedLKG is used only when re-observing an already accepted positive
// DNS checkpoint. Candidate probes and rollout proofs remain strict.
func WithRetainedLKG(ctx context.Context) context.Context {
	return context.WithValue(ctx, retainedLKGContextKey{}, true)
}

func RetainedLKGAllowed(ctx context.Context) bool {
	allowed, _ := ctx.Value(retainedLKGContextKey{}).(bool)
	return allowed
}

type connectionError struct {
	err error
}

func (failure connectionError) Error() string        { return failure.err.Error() }
func (failure connectionError) Unwrap() error        { return failure.err }
func (failure connectionError) Is(target error) bool { return target == ErrConnectionUnavailable }

type probeDeadlineError struct{}

func (probeDeadlineError) Error() string        { return ErrUnavailable.Error() }
func (probeDeadlineError) Unwrap() error        { return context.DeadlineExceeded }
func (probeDeadlineError) Is(target error) bool { return target == ErrUnavailable }

func classifyTransportError(err error) error {
	if errors.Is(err, ErrConnectionUnavailable) {
		var failure connectionError
		if errors.As(err, &failure) {
			return failure
		}
	}
	// Callers with a shorter parent budget need to distinguish cancellation
	// of their sweep from a probe that actually used its own timeout.
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return probeDeadlineError{}
	}
	var networkError net.Error
	if errors.As(err, &networkError) && networkError.Timeout() {
		return ErrUnavailable
	}
	return errors.New("placement TLS probe unavailable")
}

func Probe(ctx context.Context, host, path, address, expectedState string, timeout time.Duration) (Proof, error) {
	return probeWithPool(ctx, host, path, address, expectedState, timeout, &probeTransports)
}

func (o *FanoutObserver) Probe(ctx context.Context, host, path, address, expectedState string, timeout time.Duration) (Proof, error) {
	return probeWithPool(ctx, host, path, address, expectedState, timeout, &o.pool)
}

func probeWithPool(ctx context.Context, host, path, address, expectedState string, timeout time.Duration, pool *probeTransportPool) (Proof, error) {
	return probeDecisionWithPool(ctx, host, path, address, expectedState, "", timeout, pool)
}

// Use the same SNI authentication, direct physical address, generated nonce,
// transport budget and chain lifetime as the global probe; select an exact
// domain decision without allowing retained-LKG or global positive results.
func (o *FanoutObserver) ProbeHosted(ctx context.Context, host, path, address, state, decision string, timeout time.Duration) (Proof, error) {
	if !validHostedDecision(decision) || RetainedLKGAllowed(ctx) {
		return Proof{}, errors.New("explicit active host decision required")
	}
	return probeDecisionWithPool(ctx, host, path, address, state, decision, timeout, &o.pool)
}

func probeDecisionWithPool(ctx context.Context, host, path, address, expectedState, decision string, timeout time.Duration, pool *probeTransportPool) (Proof, error) {
	if timeout < time.Second || timeout > 10*time.Second {
		return Proof{}, errors.New("invalid route probe timeout")
	}
	if expectedState != "" && expectedState != "disabled" && expectedState != "unavailable" && expectedState != routeproof.StateExcluded {
		return Proof{}, errors.New("invalid placement probe state")
	}
	ip, err := netip.ParseAddr(address)
	if err != nil || !platformconfig.PublicDNSFlattenIP(ip) || host == "" || strings.ContainsAny(host, "/:@?#") || !strings.HasPrefix(path, "/") {
		return Proof{}, errors.New("invalid placement probe target")
	}
	nonceBytes := make([]byte, 16)
	if _, err := rand.Read(nonceBytes); err != nil {
		return Proof{}, errors.New("placement probe nonce unavailable")
	}
	nonce := hex.EncodeToString(nonceBytes)
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	transport := pool.get(host, ip.String())
	client := &http.Client{Transport: transport, Timeout: timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	target := url.URL{Scheme: "https", Host: host, Path: path}
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, target.String(), nil)
	if err != nil {
		return Proof{}, errors.New("placement probe request invalid")
	}
	req.Header.Set(routeproof.RequestHeader, "1")
	req.Header.Set(routeproof.NonceHeader, nonce)
	originKey, _ := ctx.Value(originDispatchKey{}).(string)
	originAuthorization := ""
	if decision == "" && expectedState == "" && !RetainedLKGAllowed(ctx) {
		originAuthorization = routeproof.OriginDispatchAuthorization(originKey, nonce, host, req.URL.Path)
		if originAuthorization != "" {
			req.Header.Set(routeproof.OriginDispatchAuthorizationHeader, originAuthorization)
		}
	}
	if decision != "" {
		req.Header.Set(routeproof.HostedDecisionHeader, decision)
	}
	retained := RetainedLKGAllowed(ctx)
	if retained {
		req.Header.Set(routeproof.ModeHeader, routeproof.RetainedLKGMode)
	}
	if expectedState != "" {
		req.Header.Set(routeproof.StateHeader, expectedState)
	}
	response, err := client.Do(req)
	if err != nil {
		return Proof{}, classifyTransportError(err)
	}
	defer response.Body.Close()
	checkedAt := time.Now().UTC()
	var proof Proof
	if decision != "" {
		proof, err = ParseHostedResponse(response, nonce, decision, checkedAt)
	} else {
		proof, err = parseResponse(response, nonce, checkedAt, retained)
	}
	if err != nil {
		return Proof{}, err
	}
	if proof.State != expectedState {
		return Proof{}, errors.New("placement route state proof mismatch")
	}
	if (proof.OriginDispatch != nil || proof.OriginDispatchCapability != "") && originAuthorization == "" {
		return Proof{}, errors.New("unexpected origin dispatch proof")
	}
	// A route lease cannot outlive the certificate chain that authenticated it.
	if response.TLS == nil || len(response.TLS.VerifiedChains) == 0 {
		return Proof{}, errors.New("placement TLS identity not verified")
	}
	for _, certificate := range response.TLS.VerifiedChains[0] {
		// A pooled connection may outlive its original TLS verification time.
		if checkedAt.Before(certificate.NotBefore) || !checkedAt.Before(certificate.NotAfter) {
			return Proof{}, errors.New("placement TLS identity expired or not yet valid")
		}
		if certificate.NotAfter.Before(proof.ValidUntil) {
			proof.ValidUntil = certificate.NotAfter
		}
	}
	proof.CheckedAt = checkedAt
	return proof, nil
}

func ParseResponse(response *http.Response, nonce string, now time.Time) (Proof, error) {
	return parseResponse(response, nonce, now, false)
}

func parseResponse(response *http.Response, nonce string, now time.Time, allowRetained bool) (Proof, error) {
	fail := errors.New("placement route proof invalid")
	if len(response.Header.Values(routeproof.HostedDecisionHeader)) != 0 {
		return Proof{}, fail
	}
	if response.StatusCode != http.StatusNoContent || !routeproof.ValidNonce(nonce) {
		return Proof{}, fail
	}
	for _, header := range []string{routeproof.DigestHeader, routeproof.NonceHeader, routeproof.VersionHeader, routeproof.ExpiryHeader, routeproof.EdgeHeader, routeproof.GroupHeader} {
		values := response.Header.Values(header)
		if len(values) != 1 || strings.TrimSpace(values[0]) == "" || values[0] != strings.TrimSpace(values[0]) {
			return Proof{}, fail
		}
	}
	if response.Header.Get(routeproof.NonceHeader) != nonce || response.Header.Get("Cache-Control") != "no-store" {
		return Proof{}, fail
	}
	state := response.Header.Get(routeproof.StateHeader)
	if len(response.Header.Values(routeproof.StateHeader)) > 1 || (len(response.Header.Values(routeproof.StateHeader)) == 1 && state != "disabled" && state != "unavailable" && state != routeproof.StateExcluded) {
		return Proof{}, fail
	}
	digest := response.Header.Get(routeproof.DigestHeader)
	decoded, err := hex.DecodeString(strings.TrimPrefix(digest, "sha256:"))
	if err != nil || len(decoded) != 32 || len(digest) != 71 || !strings.HasPrefix(digest, "sha256:") || strings.ToLower(digest) != digest {
		return Proof{}, fail
	}
	expires, err := time.Parse(time.RFC3339Nano, response.Header.Get(routeproof.ExpiryHeader))
	if err != nil || !expires.After(now) {
		return Proof{}, fail
	}
	var bundleExpiry time.Time
	mode, hasMode := response.Header[http.CanonicalHeaderKey(routeproof.ModeHeader)]
	original, hasOriginal := response.Header[http.CanonicalHeaderKey(routeproof.BundleExpiryHeader)]
	if hasMode || hasOriginal {
		if !allowRetained || !hasMode || !hasOriginal || len(mode) != 1 || mode[0] != routeproof.RetainedLKGMode || len(original) != 1 {
			return Proof{}, fail
		}
		bundleExpiry, err = time.Parse(time.RFC3339Nano, original[0])
		if err != nil || bundleExpiry.IsZero() || bundleExpiry.After(now) || !expires.After(bundleExpiry) || response.Header.Get(routeproof.AppTrafficHeader) != "" {
			return Proof{}, fail
		}
	}
	var binding *model.TrafficReleaseBinding
	appTraffic := response.Header.Get(routeproof.AppTrafficHeader)
	if values, ok := response.Header[http.CanonicalHeaderKey(routeproof.AppTrafficHeader)]; ok {
		decoded, err := hex.DecodeString(strings.TrimPrefix(appTraffic, "sha256:"))
		if len(values) != 1 || err != nil || len(decoded) != 32 || len(appTraffic) != 71 || !strings.HasPrefix(appTraffic, "sha256:") || strings.ToLower(appTraffic) != appTraffic || state != "" {
			return Proof{}, fail
		}
	}
	originDispatchCapability := ""
	if values := response.Header.Values(routeproof.OriginDispatchCapabilityHeader); len(values) != 0 {
		if len(values) != 1 || appTraffic == "" || state != "" || hasMode || !routeproof.ValidOriginDispatchCapability(values[0]) {
			return Proof{}, fail
		}
		originDispatchCapability = values[0]
	}
	var originDispatch *routeproof.OriginDispatch
	if values := response.Header.Values(routeproof.OriginDispatchHeader); len(values) != 0 {
		if len(values) != 1 || len(values[0]) > 128 || appTraffic == "" || state != "" || hasMode {
			return Proof{}, fail
		}
		identity, stamp, found := strings.Cut(values[0], " ")
		observedAt, err := time.Parse(time.RFC3339Nano, stamp)
		p := routeproof.OriginDispatch{Identity: identity, ObservedAt: observedAt}
		if !found || err != nil || !p.Valid(now, time.Time{}) {
			return Proof{}, fail
		}
		originDispatch = &p
	}
	if values, ok := response.Header[http.CanonicalHeaderKey(routeproof.TrafficHeader)]; ok {
		if len(values) != 1 || len(values[0]) > 8192 {
			return Proof{}, fail
		}
		raw, err := base64.RawURLEncoding.DecodeString(values[0])
		if err != nil {
			return Proof{}, fail
		}
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		if dec.Decode(&binding) != nil || binding == nil || dec.Decode(&struct{}{}) != io.EOF || trafficbinding.ValidateGroup(binding, response.Header.Get(routeproof.GroupHeader), true) != nil {
			return Proof{}, fail
		}
	}
	return Proof{BundleValidUntil: bundleExpiry, AppTrafficDigest: appTraffic, OriginDispatch: originDispatch, OriginDispatchCapability: originDispatchCapability, TrafficRelease: binding, Digest: digest, Version: response.Header.Get(routeproof.VersionHeader), EdgeID: response.Header.Get(routeproof.EdgeHeader), GroupID: response.Header.Get(routeproof.GroupHeader), ValidUntil: expires, State: state}, nil
}

// A host result has no global release attribution. Do not expose it to
// old DNS/application gates as an ordinary (or retained) route proof.
func validHostedDecision(decision string) bool {
	decoded, e := hex.DecodeString(strings.TrimPrefix(decision, "sha256:"))
	return e == nil && len(decoded) == 32 && strings.HasPrefix(decision, "sha256:") && decision == strings.ToLower(decision)
}

func ParseHostedResponse(resp *http.Response, nonce, decision string, now time.Time) (Proof, error) {
	if resp == nil || !validHostedDecision(decision) || len(resp.Header.Values(routeproof.HostedDecisionHeader)) != 1 || resp.Header.Get(routeproof.HostedDecisionHeader) != decision || resp.Header.Get(routeproof.VersionHeader) != decision {
		return Proof{}, errors.New("invalid scoped decision")
	}
	for _, h := range []string{routeproof.TrafficHeader, routeproof.ModeHeader, routeproof.AppTrafficHeader, routeproof.BundleExpiryHeader, routeproof.OriginDispatchHeader, routeproof.OriginDispatchCapabilityHeader} {
		if len(resp.Header.Values(h)) != 0 {
			return Proof{}, errors.New("mixed scoped and global proof")
		}
	}
	copy := *resp
	copy.Header = resp.Header.Clone()
	copy.Header.Del(routeproof.HostedDecisionHeader)
	proof, e := ParseResponse(&copy, nonce, now)
	if e == nil {
		proof.Kind = "hosted-route"
	}
	return proof, e
}
