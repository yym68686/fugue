package passiveobservation

import (
	"io"
	"strconv"

	"fugue/internal/observability"
)

func (s *State) WriteMetrics(w io.Writer) {
	s.mu.Lock()
	window, failures := s.window, s.failures
	s.mu.Unlock()
	observability.WriteCounterMetric(w, "fugue_edge_passive_asn_errors_total", "Passive ASN shadow observation failures.", nil, float64(failures))
	if window.ObservedAt.IsZero() {
		return
	}
	observability.WriteGaugeMetric(w, "fugue_edge_passive_asn_last_observed_timestamp_seconds", "Last completed passive ASN observation window.", nil, float64(window.ObservedAt.Unix()))
	if !window.BGPSourceAt.IsZero() {
		observability.WriteGaugeMetric(w, "fugue_edge_passive_asn_bgp_source_timestamp_seconds", "Oldest family timestamp of the bulk BGP mapping in use.", nil, float64(window.BGPSourceAt.Unix()))
	}
	const observationMetric = "fugue_edge_passive_asn_observation"
	observability.WriteMetricHeader(w, observationMetric, "Counts from the last bounded passive ASN observation window.", "gauge")
	for _, entry := range []struct {
		kind  string
		count int
	}{
		{"mapping_rules", window.Rules}, {"edges", window.Edges}, {"capped_edges", window.CappedEdges},
		{"connections", window.Coverage.Connections}, {"asn_connections", window.Coverage.Classified},
		{"tcp_rtt_connections", window.Coverage.TCPRTT}, {"asn_tcp_rtt_connections", window.Coverage.ClassifiedRTT},
		{"reused_bundle_samples", window.Coverage.ReusedBundleSamples},
		{"retained_comparisons", window.Retained}, {"preferred_comparisons", window.Preferring}, {"unretained_new_comparisons", window.Saturated},
		{"dns_nodes", window.DNSNodes}, {"dns_reads", window.DNSReads}, {"dns_answers", window.DNSAnswers},
		{"dns_ecs", window.DNSECS}, {"dns_ecs_asn_hint_upper_bound", window.DNSASNHints},
		{"dns_passive_verified", window.DNSVerified},
		{"dns_wire_verified", window.DNSWireVerified},
	} {
		observability.WriteMetricSample(w, observationMetric, map[string]string{"kind": entry.kind}, float64(entry.count))
	}
	const frontMetric = "fugue_edge_passive_front_observation"
	const frontStatus = "fugue_edge_passive_front_status"
	const rankMetric = "fugue_edge_passive_fleet_rank"
	const liveRankMetric = "fugue_edge_passive_fleet_live_rank"
	observability.WriteMetricHeader(w, frontMetric, "Last verified per-edge Front funnel snapshot.", "gauge")
	observability.WriteMetricHeader(w, frontStatus, "Status of the most recent Front read.", "gauge")
	observability.WriteMetricHeader(w, rankMetric, "Cross-ASN evidence tier; zero means unranked.", "gauge")
	observability.WriteMetricHeader(w, liveRankMetric, "Current cross-ASN evidence tier without historical fallback; zero means unranked.", "gauge")
	for _, edge := range window.Fleet {
		write := func(kind string, n uint64) {
			observability.WriteMetricSample(w, frontMetric, map[string]string{"edge": edge.ID, "kind": kind}, float64(n))
		}
		observability.WriteMetricSample(w, frontStatus, map[string]string{"edge": edge.ID, "status": edge.Status}, 1)
		write("closed_batch_samples", uint64(edge.Samples))
		if p := edge.Stats; p != nil {
			write("eligible_total", p.Eligible)
			write("recorded_total", p.Recorded)
			write("delivery_total", p.Delivery)
			write("active_samples_total", p.ActiveSamples)
			write("active_limited_total", p.ActiveLimited)
			write("no_payload_total", p.NoPayload)
			write("no_rtt_total", p.NoRTT)
			write("invalid_total", p.Invalid)
			write("lock_busy_total", p.LockBusy)
			write("prefix_limited_total", p.PrefixLimited)
			write("bucket_limited_total", p.BucketLimited)
			write("recent_forward_ok", p.RecentForwardOK)
			write("recent_forward_error", p.RecentForwardError)
		}
		for _, result := range edge.Ranks {
			rank := result.Rank
			observability.WriteMetricSample(w, rankMetric, map[string]string{
				"edge": edge.ID, "family": strconv.Itoa(rank.Family), "basis": rank.Basis,
			}, float64(rank.Tier))
			observability.WriteMetricSample(w, liveRankMetric, map[string]string{
				"edge": edge.ID, "family": strconv.Itoa(rank.Family), "basis": result.Live.Basis,
			}, float64(result.Live.Tier))
		}
	}
}
