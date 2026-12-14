package api

import (
	"context"
	"fmt"
	"net/http"
	"net/netip"
	"slices"
	"sync"
	"time"

	"fugue/internal/api/internal/networkreport"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/observability"
	"fugue/internal/passiveasn/evidence"
	"k8s.io/apimachinery/pkg/util/validation"
)

var clusterNetworkReads = make(chan struct{}, 4)

func (s *Server) handleGetClusterNetworkQuality(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "private, no-store")
	if _, ok := requirePlatformAdminMessage(w, r, "only platform admin can inspect cluster network quality"); !ok {
		return
	}
	q := r.URL.Query()
	name := q.Get("node")
	report := networkreport.New(time.Now(), q.Get("window"), name, q.Get("stall_ms"))
	if report == nil || q.Has("node") && len(validation.IsDNS1123Subdomain(name)) != 0 {
		httpx.WriteError(w, http.StatusBadRequest, "invalid network query")
		return
	}
	select {
	case clusterNetworkReads <- struct{}{}:
		defer func() { <-clusterNetworkReads }()
	default:
		httpx.WriteError(w, http.StatusTooManyRequests, "network observation busy")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
	defer cancel()
	// Do not trigger inventory reconciliation or publish a new inventory
	// as a side effect of reading diagnostics.
	inventory, cached := s.clusterNodeInventoryCache.Get()
	if !cached {
		var err error
		inventory, err = s.fetchClusterNodeInventory(ctx)
		if err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "node inventory unavailable")
			return
		}
	}
	for _, snap := range inventory {
		if (name == "" || name == snap.node.Name) && report.Find(snap.node.Name) == nil {
			report.Add(snap.node.Name)
		}
	}
	if name != "" && len(report.Nodes) == 0 {
		httpx.WriteError(w, http.StatusNotFound, "unknown cluster node")
		return
	}

	// Each read produces independent results. Merge serially so a failed
	// collector never drops another source or rewrites its observation clock.
	cfg := s.observabilityConfig.Normalize()
	var rows []map[string]any
	var current, history networkreport.Series
	var samples []model.EdgeNetworkSample
	var lookup networkreport.PeerLookup
	var live liveNetwork
	var mesh networkreport.Metric
	var tasks sync.WaitGroup
	var mu sync.Mutex
	unavailable := func(source string) {
		mu.Lock()
		defer mu.Unlock()
		report.Unavailable = append(report.Unavailable, source)
	}
	tasks.Go(func() {
		if !cfg.Enabled || cfg.ClickHouseDSN == "" {
			unavailable("requests")
			return
		}
		client := observability.NewClickHouseExporter(cfg.ClickHouseDSN, &http.Client{Timeout: cfg.ExportTimeout})
		result, e := client.QueryCompleteJSONEachRow(ctx, report.RequestQuery(), min(cfg.ClickHouseQueryMaxPayloadBytes, 2<<20))
		if e != nil {
			unavailable("requests")
			return
		}
		rows = result
		if cfg.Retention > 0 && report.Generated.Sub(report.Since) > cfg.Retention {
			unavailable("requests_limited")
		}
	})
	if endpoint, e := normalizePrometheusQueryURL(cfg.MetricsQueryURL); e == nil && cfg.Enabled && cfg.MetricsQueryURL != "" {
		tasks.Go(func() {
			var err error
			current, err = report.Bandwidth(ctx, endpoint, false)
			if err != nil || len(current) == 0 {
				unavailable("interfaces")
			}
		})
		if name != "" {
			tasks.Go(func() {
				var err error
				history, err = report.Bandwidth(ctx, endpoint, true)
				if err != nil {
					unavailable("bandwidth_history")
				}
			})
		}
	} else {
		unavailable("interfaces")
	}
	tasks.Go(func() {
		for chunk := range slices.Chunk(report.Nodes, 32) {
			ids := make([]string, 0, len(chunk))
			for _, node := range chunk {
				ids = append(ids, node.Name)
			}
			batch, e := s.store.ListPassiveEdgeNetworkSamples(ctx, ids, report.Since, report.Generated, 1024)
			if e != nil {
				unavailable("tcp")
				return
			}
			if len(batch) >= 1024 {
				counts := map[string]int{}
				for _, sample := range batch {
					counts[sample.EdgeID]++
				}
				for _, n := range counts {
					if n >= 1024 {
						unavailable("tcp_limited")
						break
					}
				}
			}
			samples = append(samples, batch...)
		}
	})
	tasks.Go(func() {
		peerCtx, stop := context.WithTimeout(ctx, 2*time.Second)
		defer stop()
		policies, e := s.passiveASNSignedMappings(peerCtx)
		if e != nil {
			unavailable("peers")
			return
		}
		bulk, at, _ := s.passiveASN.MappingSnapshot()
		source, e := evidence.SelectAttribution(policies, report.Generated, bulk, at)
		if e != nil || source.Lookup == nil || source.Rules == 0 && source.Mapping != evidence.RISMapping {
			unavailable("peers")
			return
		}
		lookup = func(prefix netip.Prefix) (string, string) {
			asn := source.Lookup(prefix)
			if asn == 0 {
				return "", ""
			}
			var region string
			for _, policy := range policies {
				for _, rule := range policy.Rules {
					block, err := netip.ParsePrefix(rule.CIDR)
					if err != nil || !block.Overlaps(prefix) {
						continue
					}
					if block.Bits() <= prefix.Bits() && block.Bits() > 0 {
						location := firstNonEmpty(rule.Region, rule.Country)
						if region != "" && region != location {
							return fmt.Sprintf("AS%d", asn), ""
						}
						region = location
					}
					break
				}
			}
			return fmt.Sprintf("AS%d", asn), region
		}
	})
	if name != "" {
		tasks.Go(func() { live = s.liveClusterNetwork(ctx, name) })
		tasks.Go(func() {
			value, count, latest, err := s.store.EdgeServiceRTT(ctx, name, report.Since, report.Generated)
			if err != nil {
				unavailable("mesh")
				return
			}
			mesh = networkreport.Metric{Value: value, Samples: count, Observed: latest}
		})
	}
	tasks.Wait()
	report.Requests(rows)
	report.TCP(samples, lookup)
	report.Interfaces(append(current, history...))
	if name != "" {
		node := report.Find(name)
		node.Metrics.Set("mesh_rtt_ms", mesh.Value, mesh.Samples, mesh.Observed)
		live.apply(node, time.Now().UTC())
	}
	report.Finish()
	httpx.WriteJSON(w, http.StatusOK, report)
}
