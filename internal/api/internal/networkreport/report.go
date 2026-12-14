// Package networkreport projects runtime observations into admin diagnostics.
// This package does not participate in routing or admission.
package networkreport

import (
	"math"
	"slices"
	"strconv"
	"time"
)

type Metric struct {
	Value    float64   `json:"value"`
	Samples  int       `json:"samples"`
	Observed time.Time `json:"observed_at"`
}

type Metrics map[string]Metric

func (m Metrics) Set(name string, value float64, samples int, observed time.Time) {
	if samples > 0 && !observed.IsZero() && value >= 0 && !math.IsInf(value, 0) && !math.IsNaN(value) {
		m[name] = Metric{value, samples, observed.UTC()}
	}
}

type Bucket struct {
	Key     string  `json:"key"`
	Metrics Metrics `json:"metrics"`
	Stalls  []int   `json:"stalls,omitempty"`
}
type Protocol struct {
	Protocol   string     `json:"protocol"`
	ProbeHost  string     `json:"probe_host,omitempty"`
	Metrics    Metrics    `json:"metrics"`
	Requests   *int       `json:"requests,omitempty"`
	Configured *bool      `json:"configured,omitempty"`
	Ready      *bool      `json:"ready,omitempty"`
	Listening  *bool      `json:"listening,omitempty"`
	Reachable  *bool      `json:"reachable,omitempty"`
	AltSvc     *bool      `json:"alt_svc,omitempty"`
	Observed   *time.Time `json:"observed_at,omitempty"`
}
type Peer struct {
	Network     string  `json:"network"`
	Region      string  `json:"region,omitempty"`
	Connections int     `json:"connections"`
	Total       int     `json:"total"`
	Metrics     Metrics `json:"metrics"`
}

type Cause struct {
	Cause    string    `json:"cause"`
	Count    int       `json:"count"`
	Examples []Example `json:"examples"`
}
type Example struct {
	ID          string `json:"id"`
	Duration    int    `json:"duration_ms"`
	Read        *int   `json:"read_ms,omitempty"`
	Gap         *int   `json:"gap_ms,omitempty"`
	Write       *int   `json:"write_ms,omitempty"`
	Dispatch    *int   `json:"dispatch_ms,omitempty"`
	File        *int   `json:"file_ms,omitempty"`
	Connect     *int   `json:"connect_ms,omitempty"`
	OriginWrite *int   `json:"origin_write_ms,omitempty"`
	OriginWait  *int   `json:"origin_wait_ms,omitempty"`
}

type Node struct {
	Name          string     `json:"name"`
	Metrics       Metrics    `json:"metrics"`
	Series        []Bucket   `json:"series,omitempty"`
	Sizes         []Bucket   `json:"sizes,omitempty"`
	Protocols     []Protocol `json:"protocols,omitempty"`
	Peers         []Peer     `json:"peers,omitempty"`
	Slow          []Cause    `json:"slow,omitempty"`
	Interface     string     `json:"interface,omitempty"`
	RequestsSince *time.Time `json:"requests_since,omitempty"`
}

type Report struct {
	Generated   time.Time `json:"generated_at"`
	Since       time.Time `json:"since"`
	Step        int       `json:"step_seconds"`
	Stall       int       `json:"stall_ms"`
	Unavailable []string  `json:"unavailable"`
	Summary     Metrics   `json:"summary"`
	Nodes       []*Node   `json:"nodes"`
	Detail      string    `json:"-"`
}

func New(now time.Time, window, node, stall string) *Report {
	span, step := 15*time.Minute, 60
	switch window {
	case "", "15m":
	case "1h":
		span, step = time.Hour, 300
	case "6h":
		span, step = 6*time.Hour, 900
	case "24h":
		span, step = 24*time.Hour, 3600
	case "7d":
		span, step = 7*24*time.Hour, 21600
	default:
		return nil
	}
	threshold := 5000
	if stall != "" {
		n, err := strconv.Atoi(stall)
		if err != nil || n < 1000 || n >= 30000 {
			return nil
		}
		threshold = n
	}
	return &Report{Generated: now.UTC(), Since: now.UTC().Add(-span), Step: step, Stall: threshold, Summary: Metrics{}, Unavailable: []string{}, Nodes: []*Node{}, Detail: node}
}

func (r *Report) Add(name string) *Node {
	n := &Node{Name: name, Metrics: Metrics{}}
	if r.Detail == name {
		for at := r.Start(r.Since); !at.After(r.Generated); at = at.Add(time.Duration(r.Step) * time.Second) {
			n.Series = append(n.Series, Bucket{Key: at.Format(time.RFC3339), Metrics: Metrics{}})
		}
	}
	r.Nodes = append(r.Nodes, n)
	return n
}
func (r *Report) Start(at time.Time) time.Time {
	return at.UTC().Truncate(time.Duration(r.Step) * time.Second)
}
func (r *Report) Point(n *Node, at time.Time) Metrics {
	i := int((r.Start(at).Unix() - r.Start(r.Since).Unix()) / int64(r.Step))
	if i < 0 || i >= len(n.Series) {
		return nil
	}
	return n.Series[i].Metrics
}
func (r *Report) Find(name string) *Node {
	for _, n := range r.Nodes {
		if n.Name == name {
			return n
		}
	}
	return nil
}
func (n *Node) Protocol(name string) *Protocol {
	for i := range n.Protocols {
		if n.Protocols[i].Protocol == name {
			return &n.Protocols[i]
		}
	}
	n.Protocols = append(n.Protocols, Protocol{Protocol: name, Metrics: Metrics{}})
	return &n.Protocols[len(n.Protocols)-1]
}

func (r *Report) Finish() {
	for _, key := range []string{"outbound_bps", "inbound_bps"} {
		var total float64
		var count int
		var oldest time.Time
		for _, node := range r.Nodes {
			if m, ok := node.Metrics[key]; ok && r.Generated.Sub(m.Observed) <= 3*time.Minute {
				total += m.Value
				count++
				if oldest.IsZero() || m.Observed.Before(oldest) {
					oldest = m.Observed
				}
			}
		}
		r.Summary.Set(key, total, count, oldest)
	}
	slices.Sort(r.Unavailable)
}
