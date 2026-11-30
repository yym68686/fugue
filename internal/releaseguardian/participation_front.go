package releaseguardian

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"time"

	"fugue/internal/edgegroupfront"
	"fugue/internal/productioncontrol"
	"fugue/internal/releaseguardian/participation"
	"fugue/internal/routeprobe"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	kubejson "sigs.k8s.io/json"
)

type participationFrontProbe func(context.Context, *corev1.Pod, *corev1.Pod, participation.RecoveryWorkerAuthority) (string, edgegroupfront.DurableActivationObservation)

const (
	frontMatchesCommitted    = "committed_worker_selected"
	frontSelectionDiffers    = "committed_worker_selection_differs"
	frontSelectionUnbound    = "front_or_worker_listener_unbound"
	frontSelectionUnreadable = "front_health_unavailable"
)

var privatePodNetworks = []netip.Prefix{
	netip.MustParsePrefix("10.0.0.0/8"),
	netip.MustParsePrefix("172.16.0.0/12"),
	netip.MustParsePrefix("192.168.0.0/16"),
	netip.MustParsePrefix("fc00::/7"),
}

// NewParticipationFrontObserver adds direct live Front reads and public
// route proofs to a recovery shadow. Private health reads stay in the
// supplied Pod CIDRs. Public proof requests use the observed, node-bound
// Service address and the approved topology's host and path.
func NewParticipationFrontObserver(networks []netip.Prefix, publicRoutes bool) (participation.RecoveryObserver, error) {
	if len(networks) == 0 || len(networks) > 8 {
		return nil, errors.New("one to eight private Front Pod CIDRs are required")
	}
	for _, p := range networks {
		if !p.IsValid() || p != p.Masked() || !slices.ContainsFunc(privatePodNetworks, func(private netip.Prefix) bool {
			return p.Bits() >= private.Bits() && private.Contains(p.Addr())
		}) {
			return nil, errors.New("Front Pod CIDR must be canonical and contained in private address space")
		}
	}
	networks = slices.Clone(networks)
	dialer := &net.Dialer{Timeout: time.Second}
	client := &http.Client{
		Timeout: 2 * time.Second,
		Transport: &http.Transport{
			DialContext: dialer.DialContext, DisableKeepAlives: true, DisableCompression: true,
			MaxResponseHeaderBytes: 16 << 10,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	probe := func(ctx context.Context, front, worker *corev1.Pod, current participation.RecoveryWorkerAuthority) (string, edgegroupfront.DurableActivationObservation) {
		return observeParticipationFront(ctx, client, networks, front, worker, current)
	}
	var observeRoute participationRouteProbe
	if publicRoutes {
		observeRoute = routeprobe.Probe
	}
	return func(ctx context.Context, kube kubernetes.Interface, namespace string, member productioncontrol.ParticipationMember,
		baseline participation.MemberObservation) (participation.RecoveryObservation, error) {
		return observeParticipationRecovery(ctx, kube, namespace, member, baseline, probe, observeRoute)
	}, nil
}

func observeParticipationFront(ctx context.Context, client *http.Client, networks []netip.Prefix, front, worker *corev1.Pod,
	current participation.RecoveryWorkerAuthority) (string, edgegroupfront.DurableActivationObservation) {
	var durable edgegroupfront.DurableActivationObservation
	ip, err := netip.ParseAddr(front.Status.PodIP)
	if err != nil || front.Spec.HostNetwork || ip.Zone() != "" || ip.String() == front.Status.HostIP ||
		!slices.ContainsFunc(networks, func(scope netip.Prefix) bool { return scope.Contains(ip) }) ||
		!runningRecoveryContainer(front, "edge-front") || !runningRecoveryContainer(worker, "caddy") {
		return frontSelectionUnbound, durable
	}
	healthPort, err := registryRehomeNamedPort(*front, "edge-front", "health")
	if err != nil || !declaredFrontHealth(front) {
		return frontSelectionUnbound, durable
	}
	wantTarget, ok := participationWorkerListener(front, worker)
	if !ok {
		return frontSelectionUnbound, durable
	}
	endpoint := url.URL{Scheme: "http", Host: net.JoinHostPort(ip.String(), strconv.Itoa(int(healthPort))),
		Path: "/healthz", RawQuery: edgegroupfront.DurableActivationQuery}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return frontSelectionUnreadable, durable
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Cache-Control", "no-cache")
	res, err := client.Do(req)
	if err != nil {
		return frontSelectionUnreadable, durable
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return frontSelectionUnreadable, durable
	}
	const limit = 8192
	raw, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	var live struct {
		edgegroupfront.ActivationHealth
		Target  string                                       `json:"https_target"`
		Durable *edgegroupfront.DurableActivationObservation `json:"durable_activation"`
	}
	if err != nil || len(raw) > limit {
		return frontSelectionUnreadable, durable
	}
	strict, err := kubejson.UnmarshalStrict(raw, &live)
	if err != nil || len(strict) != 0 {
		return frontSelectionUnreadable, durable
	}
	target, err := netip.ParseAddrPort(live.Target)
	if err != nil || target != wantTarget || !live.Matches(current.FrontGeneration, current.Slot, current.BundleGeneration,
		current.Source, current.ImageDigest) {
		return frontSelectionDiffers, durable
	}
	if live.Durable == nil {
		return frontMatchesCommitted, durable
	}
	switch live.Durable.Status {
	case edgegroupfront.DurableActivationMatched:
		if group := front.Labels[recoveryGroupLabel]; group == "" || live.Durable.Group != group ||
			!digestPattern.MatchString(live.Durable.Digest) || live.Durable.UpdatedAt.IsZero() ||
			live.Durable.UpdatedAt.After(time.Now()) || res.Header.Get("Cache-Control") != "no-store" {
			return frontMatchesCommitted, edgegroupfront.DurableActivationObservation{Status: edgegroupfront.DurableActivationDiffers}
		}
		durable = *live.Durable
		durable.UpdatedAt = durable.UpdatedAt.UTC()
	case edgegroupfront.DurableActivationDiffers, edgegroupfront.DurableActivationUnavailable:
		durable.Status = live.Durable.Status
	default:
		durable.Status = edgegroupfront.DurableActivationUnavailable
	}
	return frontMatchesCommitted, durable
}

func declaredFrontHealth(front *corev1.Pod) bool {
	for _, c := range front.Spec.Containers {
		if c.Name == "edge-front" && c.LivenessProbe != nil && c.LivenessProbe.HTTPGet != nil {
			get := c.LivenessProbe.HTTPGet
			return get.Path == "/healthz" && get.Port.String() == "health" && get.Host == "" &&
				(get.Scheme == "" || get.Scheme == corev1.URISchemeHTTP) && len(get.HTTPHeaders) == 0
		}
	}
	return false
}

func participationWorkerListener(front, worker *corev1.Pod) (netip.AddrPort, bool) {
	host, err := netip.ParseAddr(worker.Status.HostIP)
	if err != nil || !host.IsGlobalUnicast() || host.Zone() != "" || front.Spec.NodeName != worker.Spec.NodeName ||
		front.Status.HostIP != worker.Status.HostIP {
		return netip.AddrPort{}, false
	}
	var port uint16
	for _, c := range worker.Spec.Containers {
		if c.Name != "caddy" {
			continue
		}
		for _, p := range c.Ports {
			if p.Name != "https-slot" {
				continue
			}
			if port != 0 || p.HostPort != p.ContainerPort || p.HostPort < 1 || p.HostPort > 65535 ||
				(p.Protocol != "" && p.Protocol != corev1.ProtocolTCP) || !participationListenerAddress(p.HostIP, host) {
				return netip.AddrPort{}, false
			}
			port = uint16(p.HostPort)
		}
	}
	return netip.AddrPortFrom(host, port), port != 0
}

func participationListenerAddress(bind string, host netip.Addr) bool {
	if bind == "" {
		return true
	}
	ip, err := netip.ParseAddr(bind)
	return err == nil && (ip == host || ip.IsUnspecified() && ip.Is4() == host.Is4())
}

func runningRecoveryContainer(pod *corev1.Pod, name string) bool {
	var running *corev1.ContainerStatus
	for i := range pod.Status.ContainerStatuses {
		s := &pod.Status.ContainerStatuses[i]
		if s.Name != name {
			continue
		}
		if running != nil {
			return false
		}
		running = s
	}
	return running != nil && running.ContainerID != "" && running.Ready && running.State.Running != nil
}
