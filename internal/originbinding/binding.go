// Package originbinding validates the narrowly scoped, signed authority to
// dial a Kubernetes Service without resolving its logical name.
package originbinding

import (
	"errors"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	"fugue/internal/model"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	MaxLifetime = 15 * time.Minute
	// The Worker stops starting new connections early. The allocator fence
	// waits this long after expiry as well; neither side relies on zero skew.
	ClockMargin = 30 * time.Second
)

var (
	ErrMissing = errors.New("origin service binding is missing for the selected release")
	ErrInvalid = errors.New("origin service binding is invalid for this route or cluster")
	ErrExpired = errors.New("origin service binding expired")
)

// SelectApplication parses the same explicit enrollment for the Worker and
// the retirement observer. Invalid enrollment must never turn off the gate.
func SelectApplication(targets, tenant, app string) (bool, error) {
	if targets == "" {
		return false, nil
	}
	if len(targets) > 8192 {
		return false, ErrInvalid
	}
	seen := make(map[string]bool)
	selected := false
	for item := range strings.SplitSeq(targets, ",") {
		t, a, ok := strings.Cut(item, "/")
		if !ok || t == "" || a == "" || len(validation.IsValidLabelValue(t)) != 0 ||
			len(validation.IsValidLabelValue(a)) != 0 || seen[item] {
			return false, ErrInvalid
		}
		seen[item] = true
		selected = selected || (tenant == t && app == a)
	}
	return selected, nil
}

// Target returns the logical address and the literal TCP destination. Only
// exact, same-cluster application Service upstreams can carry a binding.
func Target(route model.EdgeRouteBinding, upstream model.EdgeRouteUpstream, clusterID string, now time.Time) (logical string, physical netip.AddrPort, err error) {
	b := upstream.OriginBinding
	if b == nil {
		return "", physical, ErrInvalid
	}
	if clusterID == "" || b.ClusterID != clusterID || route.AppID == "" ||
		b.AppID != route.AppID || route.TenantID == "" || b.TenantID != route.TenantID ||
		upstream.ReleaseID == "" || b.ReleaseID != upstream.ReleaseID || strings.TrimSpace(b.ServiceUID) == "" ||
		route.RuntimeID == "" || b.RuntimeID != route.RuntimeID ||
		(upstream.RuntimeID != "" && upstream.RuntimeID != route.RuntimeID) ||
		(upstream.UpstreamKind != "" && upstream.UpstreamKind != model.EdgeRouteUpstreamKindKubernetesService) ||
		(upstream.UpstreamScope != "" && upstream.UpstreamScope != model.EdgeRouteUpstreamScopeLocalService) ||
		(upstream.Status != "" && upstream.Status != model.EdgeRouteStatusActive) ||
		(route.UpstreamURL != "" && route.UpstreamURL != upstream.UpstreamURL) ||
		route.RouteKind == model.EdgeRouteKindControlPlaneAPI ||
		route.UpstreamKind != model.EdgeRouteUpstreamKindKubernetesService ||
		route.UpstreamScope != model.EdgeRouteUpstreamScopeLocalService {
		return "", physical, ErrInvalid
	}
	logical, err = ServiceAddress(upstream.UpstreamURL, b.Port)
	ip, ipErr := netip.ParseAddr(b.ClusterIP)
	if err != nil || ipErr != nil || !ip.IsGlobalUnicast() || ip.Is4In6() || ip.Zone() != "" || ip.String() != b.ClusterIP ||
		(upstream.ServicePort != 0 && upstream.ServicePort != b.Port) ||
		b.IssuedAt.IsZero() || b.ValidUntil.Sub(b.IssuedAt) <= ClockMargin ||
		b.ValidUntil.Sub(b.IssuedAt) > MaxLifetime || b.IssuedAt.After(now.Add(ClockMargin)) {
		return "", physical, ErrInvalid
	}
	if !now.Before(b.ValidUntil.Add(-ClockMargin)) {
		return "", physical, ErrExpired
	}
	return logical, netip.AddrPortFrom(ip, uint16(b.Port)), nil
}

func ServiceAddress(raw string, port int) (string, error) {
	target, err := url.Parse(raw)
	if err != nil || target == nil || target.Opaque != "" || target.User != nil || target.RawQuery != "" || target.ForceQuery ||
		target.Fragment != "" || target.RawPath != "" || (target.Path != "" && target.Path != "/") {
		return "", ErrInvalid
	}
	host := target.Hostname()
	subdomain, ok := strings.CutSuffix(host, ".svc.cluster.local")
	name, namespace, split := strings.Cut(subdomain, ".")
	if !ok || !split || len(validation.IsDNS1123Label(name)) != 0 || len(validation.IsDNS1123Label(namespace)) != 0 {
		return "", ErrInvalid
	}
	wantPort := target.Port()
	switch target.Scheme {
	case "http":
		if wantPort == "" {
			wantPort = "80"
		}
	case "https":
		if wantPort == "" {
			wantPort = "443"
		}
	default:
		return "", ErrInvalid
	}
	if port < 1 || port > 65535 || wantPort != strconv.Itoa(port) {
		return "", ErrInvalid
	}
	return net.JoinHostPort(host, wantPort), nil
}
