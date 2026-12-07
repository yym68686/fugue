package api

import (
	"io"

	"fugue/internal/cellpublication"
	"fugue/internal/observability"
)

func writeDNSRouteSourceVerificationMetrics(w io.Writer) {
	const verificationCacheMetric = "fugue_dns_route_source_verification_cache_total"
	observability.WriteMetricHeader(w, verificationCacheMetric, "DNS route source immutable verification material lookups, not trust decisions.", "counter")
	hits, misses, bypasses := cellpublication.DNSRouteSourceVerificationReuse()
	observability.WriteMetricSample(w, verificationCacheMetric, map[string]string{"result": "hit"}, float64(hits))
	observability.WriteMetricSample(w, verificationCacheMetric, map[string]string{"result": "miss"}, float64(misses))
	observability.WriteMetricSample(w, verificationCacheMetric, map[string]string{"result": "bypass"}, float64(bypasses))
}
