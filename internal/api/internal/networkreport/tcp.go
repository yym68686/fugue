package networkreport

import (
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"time"

	"fugue/internal/model"
)

type PeerLookup func(netip.Prefix) (network, region string)

type values struct {
	samples []float64
	latest  time.Time
}

func (v *values) add(x *float64, at time.Time) {
	if x != nil {
		v.samples = append(v.samples, *x)
		if at.After(v.latest) {
			v.latest = at
		}
	}
}
func (v values) median(m Metrics, key string) {
	n := len(v.samples)
	if n > 0 {
		slices.Sort(v.samples)
		m.Set(key, (v.samples[(n-1)/2]+v.samples[n/2])/2, n, v.latest)
	}
}

type tcpStats struct {
	rtt, jitter, delivery values
	sent, retrans         uint64
	windows               int
	latest                time.Time
}

func (t *tcpStats) add(s *model.EdgeClientNetworkSample) {
	t.rtt.add(s.RTTMS, s.ObservedAt)
	t.jitter.add(s.RTTVarianceMS, s.ObservedAt)
	delivery, ratio := model.EdgeClientDeliveryMetrics(s)
	t.delivery.add(delivery, s.ObservedAt)
	if ratio != nil {
		delta := s.Delivery.DataSegmentsOut - s.DeliveryBaseline.DataSegmentsOut
		t.sent += uint64(delta)
		t.retrans += uint64(min(delta, s.Delivery.RetransmittedSegments-s.DeliveryBaseline.RetransmittedSegments))
		t.windows++
		if s.ObservedAt.After(t.latest) {
			t.latest = s.ObservedAt
		}
	}
}
func (t *tcpStats) write(m Metrics) {
	t.rtt.median(m, "rtt_ms")
	t.jitter.median(m, "jitter_ms")
	t.delivery.median(m, "delivery_bytes_sec")
	m.Set("retransmission_ratio", float64(t.retrans)/float64(t.sent), t.windows, t.latest)
}

// One observation per connection per five-minute sampling interval. Never
// include a raw peer address, a DNS resolver or client-supplied geography.
func (r *Report) TCP(samples []model.EdgeNetworkSample, lookup PeerLookup) {
	type connection struct {
		edge, id string
		started  int64
	}
	type interval struct {
		connection
		from int64
	}
	selected := map[interval]*model.EdgeClientNetworkSample{}
	for _, s := range samples {
		if s.Source != model.EdgeNetworkPassiveFrontSource && s.Source != "public_front_tcp_info_v1" {
			continue
		}
		if s.ObservedAt.Before(r.Since) || !s.ObservedAt.Before(r.Generated) || r.Find(s.EdgeID) == nil || model.ValidateEdgeNetworkSample(s) != nil {
			continue
		}
		c := s.ClientNetwork
		if c == nil || !c.TCPInfoAvailable {
			continue
		}
		k := interval{connection{s.EdgeID, c.ConnectionID, c.StartedAt.UnixNano()}, c.ObservedAt.Unix() / 300}
		if old := selected[k]; old != nil {
			_, prev := model.EdgeClientDeliveryMetrics(old)
			_, next := model.EdgeClientDeliveryMetrics(c)
			if prev != nil && next == nil || (prev == nil) == (next == nil) && !old.ObservedAt.Before(c.ObservedAt) {
				continue
			}
		}
		selected[k] = c
	}
	type cohort struct{ edge, network, region string }
	type peers struct {
		tcpStats
		connections map[connection]bool
	}
	var total tcpStats
	fleet := map[string]*tcpStats{}
	timeline := map[time.Time]*tcpStats{}
	groups := map[cohort]*peers{}
	counts := map[string]int{}
	seen := map[connection]bool{}
	for k, c := range selected {
		total.add(c)
		if fleet[k.edge] == nil {
			fleet[k.edge] = new(tcpStats)
		}
		fleet[k.edge].add(c)
		if k.edge == r.Detail {
			at := r.Start(c.ObservedAt)
			if timeline[at] == nil {
				timeline[at] = new(tcpStats)
			}
			timeline[at].add(c)
		}
		if !seen[k.connection] {
			counts[k.edge]++
			seen[k.connection] = true
		}
		prefix, err := netip.ParsePrefix(strings.TrimPrefix(c.Scope, "tcp_peer:"))
		if err != nil || lookup == nil {
			continue
		}
		network, region := lookup(prefix)
		if network == "" {
			continue
		}
		key := cohort{k.edge, network, region}
		if groups[key] == nil {
			groups[key] = &peers{connections: map[connection]bool{}}
		}
		groups[key].add(c)
		groups[key].connections[k.connection] = true
	}
	total.write(r.Summary)
	for id, stats := range fleet {
		stats.write(r.Find(id).Metrics)
	}
	for at, stats := range timeline {
		if m := r.Point(r.Find(r.Detail), at); m != nil {
			stats.write(m)
		}
	}
	for k, g := range groups {
		p := Peer{Network: k.network, Region: k.region, Connections: len(g.connections), Total: counts[k.edge], Metrics: Metrics{}}
		g.write(p.Metrics)
		n := r.Find(k.edge)
		n.Peers = append(n.Peers, p)
	}
	for _, n := range r.Nodes {
		slices.SortFunc(n.Peers, func(a, b Peer) int {
			if a.Connections != b.Connections {
				return b.Connections - a.Connections
			}
			return strings.Compare(fmt.Sprint(a.Network, "/", a.Region), fmt.Sprint(b.Network, "/", b.Region))
		})
		if len(n.Peers) > 32 {
			n.Peers = n.Peers[:32]
		}
	}
}

type Socket struct {
	Available bool     `json:"tcp_info_available"`
	RTT       *float64 `json:"tcp_rtt_us"`
	Queue     *float64 `json:"tcp_notsent_bytes"`
	RTO       *float64 `json:"tcp_total_rto"`
}
type Connections struct {
	Count  int `json:"count"`
	Active []struct {
		Protocol string `json:"protocol"`
		Client   Socket `json:"client_tcp_info"`
		Worker   Socket `json:"worker_tcp_info"`
	} `json:"active"`
}

func (n *Node) Live(s Connections, at time.Time) {
	if s.Count != len(s.Active) || s.Count > 1024 {
		return
	}
	n.Metrics.Set("tcp_connections", float64(s.Count), 1, at)
	var rtts values
	var queue, inner, rto float64
	var nq, ni, nr int
	for _, x := range s.Active {
		if x.Protocol != "https" {
			continue
		}
		if x.Client.Available {
			if x.Client.Queue != nil {
				queue += *x.Client.Queue
				nq++
			}
			if x.Client.RTO != nil {
				rto += *x.Client.RTO
				nr++
			}
		}
		if x.Worker.Available {
			if x.Worker.Queue != nil {
				inner += *x.Worker.Queue
				ni++
			}
			if x.Worker.RTT != nil && *x.Worker.RTT > 0 {
				ms := *x.Worker.RTT / 1000
				rtts.add(&ms, at)
			}
		}
	}
	n.Metrics.Set("public_queue_bytes", queue, nq, at)
	n.Metrics.Set("internal_queue_bytes", inner, ni, at)
	n.Metrics.Set("rto_count", rto, nr, at)
	rtts.median(n.Metrics, "internal_rtt_ms")
}
