package originbinding

import (
	"errors"
	"maps"
	"net/netip"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
)

const (
	ServiceFinalizer      = "fugue.pro/origin-service-vip"
	ServiceLeaseUntil     = "fugue.pro/origin-service-vip-until"
	RevisionServiceLabel  = "fugue.pro/origin-service-revision"
	RevisionServicePrefix = "fugue-origin-"
	// Quantize renewal to avoid a Kubernetes write and a route publication
	// on every readiness observation.
	RenewalStep = 5 * time.Minute
)

// InspectService excludes headless, externally routed, selectorless and
// node-local Services. The caller must first prove the release owns the Service
// and compare its observed resourceVersion.
func InspectService(s *corev1.Service, port int) (netip.Addr, error) {
	if s == nil || s.UID == "" || s.ResourceVersion == "" || s.DeletionTimestamp != nil ||
		s.Spec.Type != corev1.ServiceTypeClusterIP || len(s.Spec.ExternalIPs) != 0 || s.Spec.ExternalName != "" ||
		len(s.Spec.Selector) == 0 || s.Spec.PublishNotReadyAddresses ||
		(s.Spec.InternalTrafficPolicy != nil && *s.Spec.InternalTrafficPolicy != corev1.ServiceInternalTrafficPolicyCluster) {
		return netip.Addr{}, ErrInvalid
	}
	ip, err := netip.ParseAddr(s.Spec.ClusterIP)
	if err != nil || !ip.IsGlobalUnicast() || ip.Is4In6() || ip.Zone() != "" ||
		len(s.Spec.ClusterIPs) == 0 || s.Spec.ClusterIPs[0] != ip.String() {
		return netip.Addr{}, ErrInvalid
	}
	for _, p := range s.Spec.Ports {
		if int(p.Port) == port && p.Protocol == corev1.ProtocolTCP {
			return ip, nil
		}
	}
	return netip.Addr{}, ErrInvalid
}

type LeaseMutation struct {
	UID             string
	ResourceVersion string
	Finalizers      []string
	Annotations     map[string]string
	Until           *time.Time // nil removes the annotation
}

// Reserve takes a current protected Service and produces the CAS edit that
// must complete before a lease is returned to the signer. Concurrent updates
// (including DELETE's deletionTimestamp) invalidate the CAS.
func Reserve(s *corev1.Service, now time.Time) (issued, until time.Time, change *LeaseMutation, err error) {
	if s == nil || s.UID == "" || s.ResourceVersion == "" || s.DeletionTimestamp != nil || now.IsZero() {
		return issued, until, nil, ErrInvalid
	}
	issued = now.UTC().Truncate(RenewalStep)
	until = issued.Add(MaxLifetime)
	protected := slices.Contains(s.Finalizers, ServiceFinalizer)
	recorded := s.Annotations[ServiceLeaseUntil]
	if protected != (recorded != "") {
		return issued, until, nil, ErrInvalid
	}
	if protected {
		retained, parseErr := time.Parse(time.RFC3339Nano, recorded)
		if parseErr != nil || retained.After(until.Add(ClockMargin)) {
			return issued, until, nil, ErrInvalid
		}
		if !retained.Before(until) {
			return issued, until, nil, nil
		}
	}
	finalizers := slices.Clone(s.Finalizers)
	if !protected {
		finalizers = append(finalizers, ServiceFinalizer)
	}
	return issued, until, newLeaseMutation(s, finalizers, &until), nil
}

// Release deliberately does not accept an acknowledgement from a single
// Worker: a cached snapshot on an offline Worker still has authority. Only
// the recorded maximum issued lease plus the skew margin can end protection.
func Release(s *corev1.Service, now time.Time) (*LeaseMutation, error) {
	if s == nil || s.DeletionTimestamp == nil || !slices.Contains(s.Finalizers, ServiceFinalizer) {
		return nil, nil
	}
	until, err := time.Parse(time.RFC3339Nano, s.Annotations[ServiceLeaseUntil])
	if err != nil || s.UID == "" || s.ResourceVersion == "" || now.IsZero() {
		return nil, errors.New("origin service lease cannot be released without its persisted fence")
	}
	if now.Before(until.Add(ClockMargin)) {
		return nil, nil
	}
	finalizers := slices.DeleteFunc(slices.Clone(s.Finalizers), func(f string) bool { return f == ServiceFinalizer })
	return newLeaseMutation(s, finalizers, nil), nil
}

func newLeaseMutation(s *corev1.Service, finalizers []string, until *time.Time) *LeaseMutation {
	annotations := make(map[string]string, len(s.Annotations)+1)
	maps.Copy(annotations, s.Annotations)
	return &LeaseMutation{string(s.UID), s.ResourceVersion, finalizers, annotations, until}
}
