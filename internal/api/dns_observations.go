package api

import (
	"context"
	"io"

	"fugue/internal/cellpublication"
	"fugue/internal/model"
	"fugue/internal/observability"
)

func (s *Server) StartBackgroundDNSObservations(ctx context.Context) {
	if s == nil || s.store == nil {
		return
	}
	s.dnsObservation.Run(ctx, func(ctx context.Context, observe func() error) (bool, error) {
		return s.store.WithAdvisoryLock(ctx, edgeDNSArtifactControllerLockName, observe)
	}, s.readVerifiedDNSObservationPolicy, func(err error) {
		s.log.Printf("DNS observations retained previous facts: %v", err)
	})
}

func (s *Server) readVerifiedDNSObservationPolicy() (model.PlatformArtifact, bool, error) {
	return s.verifiedPlatformArtifactForScope(model.PlatformArtifactKindPolicySnapshot, "global")
}

func (s *Server) writeDNSObservationMetrics(w io.Writer) {
	const verificationCacheMetric = "fugue_dns_route_source_verification_cache_total"
	observability.WriteMetricHeader(w, verificationCacheMetric, "DNS route source immutable verification material lookups, not trust decisions.", "counter")
	hits, misses, bypasses := cellpublication.DNSRouteSourceVerificationReuse()
	observability.WriteMetricSample(w, verificationCacheMetric, map[string]string{"result": "hit"}, float64(hits))
	observability.WriteMetricSample(w, verificationCacheMetric, map[string]string{"result": "miss"}, float64(misses))
	observability.WriteMetricSample(w, verificationCacheMetric, map[string]string{"result": "bypass"}, float64(bypasses))
	s.dnsObservation.WriteMetrics(w)
}
