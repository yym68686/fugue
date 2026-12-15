package edgequality

import (
	"slices"
	"strings"
	"testing"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/clientmeasurement"
	"fugue/internal/model"
)

func latencyFixture() Snapshot {
	s := pairedAlgorithmFixture()
	s.Policy = DefaultLastValidPolicy()
	s.Policy.AdvantageMS, s.Policy.AdvantageRatio = 30, .10
	s.PathPrefix, s.Scope = "/", "global"
	s.LatencyComparison = &LatencyComparison{Version: "paired-latency-v1", OriginRoundTrips: 2}
	for i := range s.Observations {
		o := &s.Observations[i]
		o.Scope = s.Scope
		o.ServiceFailureRate = number(0)
		o.DownloadBPS = number(1 << 20)
		o.ClientFailureRate = number(0)
		o.ClientNetworkMS = number(160)
		o.ServiceNetworkMS = number(40)
		if o.EdgeID == "edge-b" {
			o.ServiceNetworkMS = number(20)
			if o.ObservedAt.Before(s.CapturedAt.Add(-5*time.Minute)) && o.ObservedAt.After(s.CapturedAt.Add(-10*time.Minute)) {
				o.ClientNetworkMS = number(210)
			}
		}
	}
	return s
}

func TestPairedLatencyMajorityAndOrigin(t *testing.T) {
	s := latencyFixture()
	got := evaluateNetwork(s)
	if got.Hypothesis != "switch" || got.SustainedBuckets != 2 || got.ProposedEdgeID != "edge-b" {
		t.Fatalf("expected two of three: %+v", got.Comparisons)
	}
	windows := got.Comparisons[0].PairedWindows
	if len(windows) != 3 || windows[1].State != "insufficient_gain" || windows[0].MedianGainMS != 40 {
		t.Fatal(windows)
	}
	s.LatencyComparison.OriginRoundTrips = 1
	if evaluateNetwork(s).Hypothesis != "hold" {
		t.Fatal("reuse must not assume two trips")
	}
	s.LatencyComparison = nil
	if evaluateNetwork(s).Hypothesis != "hold" {
		t.Fatal("legacy v8 must still require interval separation")
	}
}

func TestPairedLatencyMissingWindowAndFreshCapacity(t *testing.T) {
	s := latencyFixture()
	s.Observations = slices.DeleteFunc(s.Observations, func(o Observation) bool {
		return o.ObservedAt.Before(s.CapturedAt.Add(-5*time.Minute)) && o.ObservedAt.After(s.CapturedAt.Add(-10*time.Minute))
	})
	if got := evaluateNetwork(s); got.Hypothesis != "switch" || got.SustainedBuckets != 2 || got.Comparisons[0].PairedWindows[1].State != "missing" {
		t.Fatalf("one gap incorrectly vetoed two complete windows: %+v", got.Comparisons)
	}
	s.CapturedAt = s.CapturedAt.Add(2 * time.Minute)
	if got := evaluateNetwork(s); got.Hypothesis != "hold" {
		t.Fatal("old votes bypassed live capacity freshness")
	}
}

func TestPairedLatencyChoosesBestSustainedSaving(t *testing.T) {
	s := latencyFixture()
	third := s.Candidates[1]
	third.EdgeID = "edge-c"
	s.Candidates = append(s.Candidates, third)
	for _, o := range s.Observations {
		if o.EdgeID != "edge-b" {
			continue
		}
		o.ID += "-c"
		o.EdgeID, o.ClientNetworkMS, o.ServiceNetworkMS = third.EdgeID, number(60), number(24)
		s.Observations = append(s.Observations, o)
	}
	for range 2 {
		got := evaluateNetwork(s)
		if got.ProposedEdgeID != "edge-c" || len(got.Comparisons) != 2 {
			t.Fatalf("origin-only order preempted larger paired savings: %+v", got.Comparisons)
		}
		slices.Reverse(s.Candidates)
		slices.Reverse(s.Observations)
	}
}

func TestPairedLatencyBoundaryCountsSlowAttemptOnce(t *testing.T) {
	s := latencyFixture()
	first := Observation{ClientProbeRoundID: "round", ObservedAt: s.CapturedAt.Add(-301 * time.Second)}
	last := Observation{ClientProbeRoundID: "round", ObservedAt: s.CapturedAt.Add(-299 * time.Second)}
	windows := latencyBuckets(s, []Observation{first}, []Observation{last})
	if len(windows[0].pairs) != 1 || len(windows[1].pairs) != 0 {
		t.Fatal("lost or duplicated boundary pair")
	}
	last.ObservedAt = s.CapturedAt
	if len(latencyBuckets(s, []Observation{first}, []Observation{last})[1].pairs) != 0 {
		t.Fatal("unfinished window voted")
	}
}

func TestGlobalPairedSwitchRequiresIndependentAgreeingNetworks(t *testing.T) {
	s := latencyFixture()
	result := evaluateNetwork(s)
	if result.Hypothesis != "switch" || result.ProposedEdgeID != "edge-b" || result.Comparisons[0].OriginWinningBuckets < 2 {
		t.Fatalf("strong origin savings in two windows did not qualify globally: %+v", result)
	}

	clientOnly := latencyFixture()
	for i := range clientOnly.Observations {
		if clientOnly.Observations[i].EdgeID == "edge-b" {
			clientOnly.Observations[i].ClientNetworkMS = number(60)
			clientOnly.Observations[i].ServiceNetworkMS = number(40)
		}
	}
	result = evaluateNetwork(clientOnly)
	if result.Hypothesis != "hold" || !slices.Contains(result.Blockers, "global_switch_origin_gain_required") {
		t.Fatalf("one network moved a global answer using only its client path: %+v", result)
	}

	agreeing := latencyFixture()
	disagreeing := latencyFixture()
	for i := range agreeing.Observations {
		observation := agreeing.Observations[i]
		observation.ID += "-peer2"
		observation.ClientProbeRoundID += "-peer2"
		observation.ClientCohort = "tcp_peer:198.51.100.0/24"
		agreeing.Observations = append(agreeing.Observations, observation)
		observation = disagreeing.Observations[i]
		observation.ID += "-peer2"
		observation.ClientProbeRoundID += "-peer2"
		observation.ClientCohort = "tcp_peer:198.51.100.0/24"
		if observation.EdgeID == "edge-b" {
			observation.ClientNetworkMS = number(260)
		}
		disagreeing.Observations = append(disagreeing.Observations, observation)
	}
	if result := evaluateNetwork(agreeing); result.Hypothesis != "switch" || result.ProposedEdgeID != "edge-b" {
		t.Fatalf("independent networks with the same winner did not qualify: %+v", result)
	}
	if result := evaluateNetwork(disagreeing); result.Hypothesis != "hold" {
		t.Fatalf("global switch ignored a network that measured the reverse winner: %+v", result)
	}
}

func TestPairedLatencyKeepsSeparateDeliveryAndReliabilityGuards(t *testing.T) {
	t.Run("delivery", func(t *testing.T) {
		s := latencyFixture()
		for i := range s.Observations {
			if s.Observations[i].EdgeID == "edge-b" {
				s.Observations[i].DownloadBPS = number(1 << 18)
			}
		}
		result := evaluateNetwork(s)
		if result.Hypothesis != "hold" || len(result.Comparisons) != 1 || result.Comparisons[0].PairedGuard != "delivery" {
			t.Fatalf("large transfer regression did not block the route: %+v", result.Comparisons)
		}
	})
	t.Run("service reliability", func(t *testing.T) {
		s := latencyFixture()
		for i := range s.Observations {
			if s.Observations[i].EdgeID == "edge-b" {
				s.Observations[i].ServiceFailureRate = number(0.1)
			}
		}
		result := evaluateNetwork(s)
		if result.Hypothesis != "hold" || len(result.Comparisons) != 1 || result.Comparisons[0].PairedGuard != "reliability" {
			t.Fatalf("service failure regression did not block the route: %+v", result.Comparisons)
		}
	})
}

func TestClientProbeFailuresCountAtEveryRequestStage(t *testing.T) {
	for _, failure := range []string{"connect", "tls", "response", "body", "integrity"} {
		t.Run(failure, func(t *testing.T) {
			s := latencyFixture()
			probeReportsForSnapshot(t, &s, "edge-b", failure)
			var failed *Observation
			for i := range s.Observations {
				if s.Observations[i].EdgeID == "edge-b" && s.Observations[i].ClientProbeRoundID != "" {
					failed = &s.Observations[i]
					break
				}
			}
			if failed == nil || failed.ClientFailureRate == nil || *failed.ClientFailureRate != 1 || failed.DownloadBPS != nil {
				t.Fatalf("%s outcome disappeared from the paired failure denominator: %+v", failure, failed)
			}
		})
	}
	legacy := latencyFixture()
	legacy.LatencyComparison = nil
	probeReportsForSnapshot(t, &legacy, "edge-b", "tls")
	for _, observation := range legacy.Observations {
		if observation.EdgeID == "edge-b" && observation.ClientProbeRoundID != "" {
			t.Fatal("a legacy receipt would gain a new failure sample on replay")
		}
	}
}

// probeReportsForSnapshot builds report-backed client measurements while
// retaining service and capacity measurements as independent observations.
func probeReportsForSnapshot(t *testing.T, s *Snapshot, failedEdge, failure string) {
	t.Helper()
	keys := bundleauth.NewKeyring("synthetic-quality-key", "key-a", "", "", nil)
	routeDigest := "sha256:" + strings.Repeat("a", 64)
	endpointDigest := "sha256:" + strings.Repeat("b", 64)
	seed := strings.Repeat("ab", 32)
	bodyDigest := clientmeasurement.Digest(clientmeasurement.Payload(seed))
	targets := []string{}
	candidates := map[string]Candidate{}
	for _, candidate := range s.Candidates {
		candidate.RouteGeneration = routeDigest
		candidates[candidate.EdgeID] = candidate
		targets = append(targets, candidate.EdgeID)
	}
	if len(targets) != 2 {
		t.Fatalf("test fixture needs two physical edges, got %v", targets)
	}
	if targets[0] > targets[1] {
		targets[0], targets[1] = targets[1], targets[0]
	}
	for i := range s.Candidates {
		s.Candidates[i].RouteGeneration = routeDigest
	}
	s.Scope = "global"
	byRound := map[string]map[string]Observation{}
	serviceObservations := make([]Observation, 0, len(s.Observations))
	for _, original := range s.Observations {
		original.Scope, original.RouteGeneration = s.Scope, routeDigest
		service := original
		service.ID += "-service"
		service.ClientProbeRoundID, service.ClientCohort, service.ClientSource = "", "", ""
		service.ClientNetworkMS, service.UploadBPS, service.DownloadBPS = nil, nil, nil
		service.ClientFailureRate, service.ClientRetransmissionRate = nil, nil
		serviceObservations = append(serviceObservations, service)
		if original.ClientProbeRoundID == "" {
			continue
		}
		if byRound[original.ClientProbeRoundID] == nil {
			byRound[original.ClientProbeRoundID] = map[string]Observation{}
		}
		byRound[original.ClientProbeRoundID][original.EdgeID] = original
	}
	s.Observations = serviceObservations
	roundIDs := make([]string, 0, len(byRound))
	for roundID := range byRound {
		roundIDs = append(roundIDs, roundID)
	}
	slices.Sort(roundIDs)
	s.ClientProbeReports = make([]model.EdgeClientProbeReport, 0, len(roundIDs))
	for _, roundID := range roundIDs {
		measurements := byRound[roundID]
		if len(measurements) != len(targets) {
			t.Fatalf("round %s did not cover every edge: %v", roundID, measurements)
		}
		first := measurements[targets[0]]
		issuedAt := first.ObservedAt.Add(-5 * time.Second)
		plan := model.EdgeClientProbePlan{Schema: "fugue.client-probe-plan/v1", RoundID: roundID, ObserverLabel: "synthetic-observer"}
		report := model.EdgeClientProbeReport{Schema: "fugue.client-probe-report/v1"}
		for _, edgeID := range targets {
			observation := measurements[edgeID]
			candidate := candidates[edgeID]
			attemptID := "attempt-" + roundID + "-" + edgeID
			permit, err := clientmeasurement.SignPermit(model.EdgeClientProbePermit{
				Schema: "fugue.client-probe-permit/v1", RoundID: roundID, AttemptID: attemptID, ObserverID: "observer-a",
				Hostname: observation.Hostname, Path: "/", TrafficClass: observation.TrafficClass, EdgeID: edgeID, EdgeGroupID: candidate.EdgeGroupID,
				Address: "8.8.8.8", RouteDigest: routeDigest, BundleVersion: "bundle-a", IssuedAt: issuedAt, ExpiresAt: issuedAt.Add(90 * time.Second),
				BodyBytes: clientmeasurement.BodyBytes, BodySeed: seed, BodySHA256: bodyDigest, TargetEdgeIDs: targets,
			}, keys)
			if err != nil {
				t.Fatal(err)
			}
			plan.Permits = append(plan.Permits, permit)
			outcome := model.EdgeClientProbeOutcome{AttemptID: attemptID, StartedAt: observation.ObservedAt.Add(-3 * time.Second), CompletedAt: observation.ObservedAt}
			if edgeID == failedEdge && failure != "" {
				outcome.Failure = failure
			} else {
				rtt := 50.0
				if observation.ClientNetworkMS != nil {
					rtt = *observation.ClientNetworkMS
				}
				observed := observation.ObservedAt.Add(-time.Second)
				attestation, err := clientmeasurement.SignAttestation(model.EdgeClientProbeAttestation{
					Schema: "fugue.client-probe-attestation/v1", AttemptID: attemptID, EdgeID: edgeID, EdgeGroupID: candidate.EdgeGroupID,
					RouteDigest: routeDigest, BundleVersion: "bundle-a", ObservedAt: observed,
					ClientNetwork: model.EdgeClientNetworkSample{ConnectionID: attemptID, Slot: "a", Scope: "tcp_peer:203.0.113.0/24", StartedAt: outcome.StartedAt, ObservedAt: observed, TCPInfoAvailable: true, RTTMS: &rtt,
						Backend: &model.EdgeClientNetworkBackend{Namespace: "system", PodName: "front", PodUID: "pod-a", PodVersion: "1", ServiceName: "public", ServiceUID: "service-a", ServiceVersion: "1", EndpointsDigest: endpointDigest}},
				}, keys)
				if err != nil {
					t.Fatal(err)
				}
				outcome.BytesReceived, outcome.BodySHA256, outcome.BodySeconds, outcome.Attestation = clientmeasurement.BodyBytes, bodyDigest, 1, &attestation
			}
			report.Outcomes = append(report.Outcomes, outcome)
		}
		report.Plan = plan
		s.ClientProbeReports = append(s.ClientProbeReports, report)
	}
	observations, err := ClientProbeObservations(*s)
	if err != nil {
		t.Fatal(err)
	}
	s.Observations = append(s.Observations, observations...)
}
