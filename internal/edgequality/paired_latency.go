package edgequality

import (
	"math"
	"sort"
	"time"

	"fugue/internal/model"
)

// Receipts record the exact transport assumption. The publishing API derives
// it from the frozen owner and checks it again before installing an order.
type LatencyComparison struct {
	Version          string `json:"version"`
	OriginRoundTrips int    `json:"origin_round_trips"`
}

func (c *LatencyComparison) version() string {
	if c == nil {
		return ""
	}
	return c.Version
}

type PairedWindow struct {
	State              string  `json:"state"`
	Pairs              int     `json:"pairs"`
	SuccessPairs       int     `json:"success_pairs"`
	IncumbentFailures  int     `json:"incumbent_failures"`
	ChallengerFailures int     `json:"challenger_failures"`
	MedianGainMS       float64 `json:"median_gain_ms"`
	MedianBaselineMS   float64 `json:"median_baseline_ms"`
	MedianOriginGainMS float64 `json:"median_origin_gain_ms"`
}

// A slow transfer across a UTC boundary stays in the denominator. Assign both
// attempts to the later completion, never to an unfinished window.
type latencyPair struct{ current, next Observation }
type latencyBucket struct {
	current, next []Observation
	pairs         []latencyPair
}

func latencyBuckets(s Snapshot, current, next []Observation) [3]latencyBucket {
	var windows [3]latencyBucket
	width := int64(s.Policy.BucketSeconds)
	index := func(t time.Time) int64 { return s.CapturedAt.Unix()/width - 1 - t.Unix()/width }
	rounds := map[string]Observation{}
	for _, o := range current {
		if o.ClientProbeRoundID != "" {
			rounds[o.ClientProbeRoundID] = o
		}
		if i := index(o.ObservedAt); o.ClientProbeRoundID == "" && i >= 0 && i < 3 {
			windows[i].current = append(windows[i].current, o)
		}
	}
	for _, o := range next {
		if i := index(o.ObservedAt); o.ClientProbeRoundID == "" && i >= 0 && i < 3 {
			windows[i].next = append(windows[i].next, o)
		}
		other, ok := rounds[o.ClientProbeRoundID]
		if !ok {
			continue
		}
		delete(rounds, o.ClientProbeRoundID)
		i := min(index(other.ObservedAt), index(o.ObservedAt))
		if i >= 0 && i < 3 {
			windows[i].current = append(windows[i].current, other)
			windows[i].next = append(windows[i].next, o)
			windows[i].pairs = append(windows[i].pairs, latencyPair{other, o})
		}
	}
	return windows
}

func comparePairedLatency(s Snapshot, current, next Candidate, obs map[string][]Observation, c *NetworkComparison) {
	windows := latencyBuckets(s, obs[current.EdgeID], obs[next.EdgeID])
	policy := s.Policy
	policy.RequiredBuckets = 1
	policy.EvidenceMaxAgeSeconds = policy.WindowSeconds
	width := time.Duration(policy.BucketSeconds) * time.Second
	end := time.Unix(s.CapturedAt.Unix()/int64(policy.BucketSeconds)*int64(policy.BucketSeconds), 0).UTC()
	var all deliverySamples
	opposed := false
	for _, w := range windows {
		at := end.Add(-time.Nanosecond)
		a := assessNetworkAt(current, w.current, policy, s.CapturedAt, at, c.Cohort)
		b := assessNetworkAt(next, w.next, policy, s.CapturedAt, at, c.Cohort)
		vote := pairedVote(s, w.pairs, a, b, &all)
		c.PairedWindows = append(c.PairedWindows, vote)
		opposed = opposed || vote.State == "opposed"
		if vote.State == "passed" {
			c.SustainedBuckets++
			if vote.MedianOriginGainMS >= s.Policy.AdvantageMS {
				c.OriginWinningBuckets++
			}
		}
		end = end.Add(-width)
	}
	switch {
	case !c.Ready:
		c.PairedGuard = "insufficient_evidence"
	case all.challengerFailures > all.incumbentFailures || serviceReliabilityRegressed(c.IncumbentMetrics, c.ChallengerMetrics):
		c.PairedGuard = "reliability"
	case all.regressed():
		c.PairedGuard = "delivery"
	case opposed && c.SustainedBuckets > 0:
		c.PairedGuard = "conflicting_windows"
	}
	c.Advantageous = c.PairedGuard == "" && c.SustainedBuckets >= requiredPairedWins(s.Policy)
}

// Keep live proof, capacity and freshness checks. Only the minimum
// evidence coverage changes with the decision rule.
func networkReadinessPolicy(snapshot Snapshot) Policy {
	p := snapshot.Policy
	if snapshot.LatencyComparison != nil {
		p.RequiredBuckets = requiredPairedWins(p)
	}
	return p
}

// Rank by the saving achieved in at least two completed windows. Missing
// and losing windows contribute zero. A single spike cannot win the tie.
func sustainedGain(windows []PairedWindow) float64 {
	var gains [3]float64
	for i, w := range windows {
		if w.State == "passed" {
			gains[i] = w.MedianGainMS
		}
	}
	return networkQuantile(sortedNetworkValues(gains[:]), .5)
}

func requiredPairedWins(policy Policy) int {
	return policy.RequiredBuckets/2 + 1
}

func serviceReliabilityRegressed(current, next map[string]Metric) bool {
	a, b := current["service_failure_rate"], next["service_failure_rate"]
	// A missing baseline cannot justify moving to a known failing path.
	return b.State == "observed" && b.Value > 0 && (a.State != "observed" || b.Value > a.Value)
}

type deliverySamples struct {
	incumbentFailures, challengerFailures int
	current, next                         []float64
}

// Transfer latency for the same 1 MiB, independent of packet size or RTT.
// Check typical delivery and, when at least ten pairs exist, the slow tail.
// A single outlier is insufficient to estimate a p90 regression.
func (d deliverySamples) regressed() bool {
	if len(d.current) < 3 {
		return false
	}
	a, b := sortedNetworkValues(d.current), sortedNetworkValues(d.next)
	worse := func(q float64) bool {
		base, other := networkQuantile(a, q), networkQuantile(b, q)
		return other > 1.5*base && other-base > 500
	}
	return worse(.5) || len(a) >= 10 && worse(.9)
}

func pairedVote(s Snapshot, pairs []latencyPair, a, b Assessment, all *deliverySamples) PairedWindow {
	v := PairedWindow{State: "missing"}
	var gains, baseline, alternative []float64
	var samples deliverySamples
	origin := func(x Assessment) float64 {
		return x.Metrics["service_network_ms"].Value*float64(s.LatencyComparison.OriginRoundTrips) + x.Metrics["capacity_utilization"].Value*s.Policy.CapacityCostMS
	}
	if a.Metrics["service_network_ms"].State == "observed" && b.Metrics["service_network_ms"].State == "observed" {
		v.MedianOriginGainMS = (a.Metrics["service_network_ms"].Value - b.Metrics["service_network_ms"].Value) * float64(s.LatencyComparison.OriginRoundTrips)
	}
	for _, p := range pairs {
		left, right := p.current, p.next
		if left.ClientFailureRate == nil || right.ClientFailureRate == nil {
			continue
		}
		v.Pairs++
		if *left.ClientFailureRate > 0 {
			v.IncumbentFailures++
		}
		if *right.ClientFailureRate > 0 {
			v.ChallengerFailures++
		}
		if *left.ClientFailureRate > 0 || *right.ClientFailureRate > 0 || left.ClientNetworkMS == nil || right.ClientNetworkMS == nil ||
			left.DownloadBPS == nil || right.DownloadBPS == nil || *left.DownloadBPS <= 0 || *right.DownloadBPS <= 0 {
			continue
		}
		x, y := float64(1000<<20) / *left.DownloadBPS, float64(1000<<20) / *right.DownloadBPS
		samples.current = append(samples.current, x)
		samples.next = append(samples.next, y)
		before, after := *left.ClientNetworkMS+origin(a), *right.ClientNetworkMS+origin(b)
		if s.TrafficClass == "large_body_api" || s.TrafficClass == "static_cacheable" {
			before += x
			after += y
		}
		gains = append(gains, before-after)
		baseline = append(baseline, before)
		alternative = append(alternative, after)
	}
	all.current = append(all.current, samples.current...)
	all.next = append(all.next, samples.next...)
	all.incumbentFailures += v.IncumbentFailures
	all.challengerFailures += v.ChallengerFailures
	v.SuccessPairs = len(gains)
	if !a.Ready || !b.Ready || v.Pairs < s.Policy.MinimumRecords {
		return v
	}
	sort.Float64s(gains)
	sort.Float64s(baseline)
	v.MedianGainMS = networkQuantile(gains, .5)
	v.MedianBaselineMS = networkQuantile(baseline, .5)
	switch {
	case v.ChallengerFailures > v.IncumbentFailures || serviceReliabilityRegressed(a.Metrics, b.Metrics):
		v.State = "reliability"
	case samples.regressed():
		v.State = "delivery"
	case v.IncumbentFailures*2 > v.Pairs && v.ChallengerFailures == 0 && b.Metrics["download_bps"].State == "observed":
		// Preserve recovery when the incumbent cannot complete a transfer.
		v.State = "passed"
	case v.SuccessPairs < s.Policy.MinimumRecords:
		v.State = "missing"
	case v.MedianGainMS >= pairedMargin(s.Policy, v.MedianBaselineMS):
		v.State = "passed"
	case s.LatencyComparison.Version == model.PairedLatencyV2 && incumbentWins(s.Policy, gains, alternative):
		v.State = "opposed"
	default:
		v.State = "insufficient_gain"
	}
	return v
}

// Use the same test with the challenger as baseline. For an even number
// of sorted gains, the lower median in reverse uses the upper middle value.
func incumbentWins(p Policy, sortedGains, challengerCosts []float64) bool {
	sort.Float64s(challengerCosts)
	reverseGain := -sortedGains[len(sortedGains)/2]
	return reverseGain >= pairedMargin(p, networkQuantile(challengerCosts, .5))
}

func pairedMargin(p Policy, baseline float64) float64 {
	return math.Max(p.AdvantageMS, baseline*p.AdvantageRatio)
}
