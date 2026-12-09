package networkwitness

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/routeprobe"
	"fugue/internal/testkit"
)

func networkWitnessFixture(now time.Time) (model.EdgeNetworkSample, routeprobe.Proof) {
	value := 8.25
	sample := model.EdgeNetworkSample{ID: "sample-a", EdgeID: "edge-a", EdgeGroupID: "group-a", Hostname: "app.example.test", PathPrefix: "/",
		TrafficClass: "streaming", RouteDigest: "sha256:" + strings.Repeat("a", 64), BundleVersion: "bundle-a", ServiceTarget: "app.tenant.svc.cluster.local:3000",
		Source: "service_endpoint_tcp_info_v1", ServiceRTTMS: &value, ObservedAt: now.Add(-time.Second)}
	proof := routeprobe.Proof{EdgeID: sample.EdgeID, GroupID: sample.EdgeGroupID, Digest: sample.RouteDigest, Version: sample.BundleVersion, CheckedAt: now, ValidUntil: now.Add(time.Minute)}
	return sample, proof
}

func TestNetworkWitnessBatchBoundsAndRotatesUniversalRoutes(t *testing.T) {
	now := time.Now().UTC()
	var state Observer
	seen := map[string]bool{}
	for round := 0; round < 4; round++ {
		at := now.Add(time.Duration(round) * 30 * time.Second)
		samples := []model.EdgeNetworkSample{}
		for index := 0; index < 251; index++ {
			sample, _ := networkWitnessFixture(at)
			sample.ID, sample.Hostname = fmt.Sprintf("sample-%d", index), fmt.Sprintf("route-%03d.example.test", index)
			samples = append(samples, sample)
		}
		node := model.EdgeNode{ID: samples[0].EdgeID, EdgeGroupID: samples[0].EdgeGroupID}
		batch := state.selectBatch(node, samples, at, 96)
		testkit.Require(t, !(len(batch) != 96 || state.inFlight != 1 || len(state.selectBatch(node, samples, at, 96)) != 0), "batch exceeds per-node or concurrency budget", len(batch), state.inFlight)
		for _, sample := range batch {
			seen[sample.Hostname] = true
		}
		state.release()
	}
	testkit.Require(t, len(seen) == 251, "universal witness rotation starved routes", len(seen))
	for _, value := range []string{"", "invalid", "0", "129"} {
		t.Setenv("FUGUE_EDGE_NETWORK_WITNESS_BATCH_SIZE", value)
		testkit.Require(t, networkWitnessBatchSize() == 1, "invalid explicit budget enabled universal probes")
	}
	t.Setenv("FUGUE_EDGE_NETWORK_WITNESS_BATCH_SIZE", "96")
	testkit.Require(t, networkWitnessBatchSize() == 96, "explicit batch budget ignored")
}

func TestNetworkWitnessBatchRejectsForeignAndStaleSamples(t *testing.T) {
	now := time.Now().UTC()
	sample, _ := networkWitnessFixture(now)
	node := model.EdgeNode{ID: sample.EdgeID, EdgeGroupID: sample.EdgeGroupID}
	var state Observer
	for _, edit := range []func(*model.EdgeNetworkSample){
		func(value *model.EdgeNetworkSample) { value.EdgeID = "another-edge" },
		func(value *model.EdgeNetworkSample) { value.EdgeGroupID = "another-group" },
		func(value *model.EdgeNetworkSample) { value.ObservedAt = now.Add(-2 * time.Minute) },
		func(value *model.EdgeNetworkSample) { value.ObservedAt = now.Add(time.Minute) },
		func(value *model.EdgeNetworkSample) { value.RouteDigest = "invalid" },
	} {
		changed := sample
		edit(&changed)
		if batch := state.selectBatch(node, []model.EdgeNetworkSample{changed}, now, 96); len(batch) != 0 || state.inFlight != 0 {
			t.Fatal("invalid raw sample consumed batch budget", batch)
		}
	}
	for index := 0; index < 4; index++ {
		changed := sample
		changed.EdgeID = fmt.Sprintf("edge-%d", index)
		testkit.Require(t, len(state.selectBatch(model.EdgeNode{ID: changed.EdgeID, EdgeGroupID: changed.EdgeGroupID}, []model.EdgeNetworkSample{changed}, now, 96)) == 1, "available batch slot rejected")
	}
	testkit.Require(t, len(state.selectBatch(node, []model.EdgeNetworkSample{sample}, now, 96)) == 0, "global batch concurrency exceeded")
	state.release()
	testkit.Require(t, len(state.selectBatch(node, []model.EdgeNetworkSample{sample}, now, 96)) == 1, "batch slot leaked")
}

func TestNetworkWitnessRequiresExactPublicTLSProof(t *testing.T) {
	now := time.Now().UTC()
	for _, test := range []struct {
		name string
		edit func(*model.EdgeNetworkSample, *routeprobe.Proof)
	}{
		{"physical_edge", func(sample *model.EdgeNetworkSample, proof *routeprobe.Proof) { proof.EdgeID = "edge-b" }},
		{"group", func(sample *model.EdgeNetworkSample, proof *routeprobe.Proof) { proof.GroupID = "group-b" }},
		{"bundle_missing", func(sample *model.EdgeNetworkSample, proof *routeprobe.Proof) { proof.Version = "" }},
		{"digest", func(sample *model.EdgeNetworkSample, proof *routeprobe.Proof) {
			proof.Digest = "sha256:" + strings.Repeat("b", 64)
		}},
		{"excluded", func(sample *model.EdgeNetworkSample, proof *routeprobe.Proof) { proof.State = "excluded" }},
		{"future", func(sample *model.EdgeNetworkSample, proof *routeprobe.Proof) { proof.CheckedAt = now.Add(time.Second) }},
		{"stale", func(sample *model.EdgeNetworkSample, proof *routeprobe.Proof) {
			proof.CheckedAt = now.Add(-time.Minute)
		}},
		{"expired", func(sample *model.EdgeNetworkSample, proof *routeprobe.Proof) { proof.ValidUntil = now }},
		{"old_sample", func(sample *model.EdgeNetworkSample, proof *routeprobe.Proof) {
			sample.ObservedAt = now.Add(-3 * time.Minute)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			sample, proof := networkWitnessFixture(now)
			test.edit(&sample, &proof)
			if _, err := FromProof(sample, "203.0.113.5", proof, now); err == nil {
				t.Fatal("invalid witness accepted")
			}
		})
	}
	sample, proof := networkWitnessFixture(now)
	witness, err := FromProof(sample, "203.0.113.5", proof, now)
	testkit.Require(t, !(err != nil || witness.ServiceRTTMS != nil || witness.ClientNetwork != nil || !model.EdgeNetworkWitnessMatches(sample, witness)), "witness fabricated a metric or lost identity", witness, err)
}

func TestNetworkWitnessRenewalRecordsActualVersionWithoutRebindingOldSample(t *testing.T) {
	now := time.Now().UTC()
	sample, proof := networkWitnessFixture(now)
	proof.Version = "renewed-bundle"
	witness, err := FromProof(sample, "203.0.113.5", proof, now)
	testkit.Require(t, !(err != nil || witness.BundleVersion != proof.Version || witness.BundleVersion == sample.BundleVersion || model.EdgeNetworkWitnessMatches(sample, witness)), "bundle renewal relabeled an old measurement", witness, err)
	next := sample
	next.ID, next.BundleVersion, next.ObservedAt = "subsequent-real-sample", proof.Version, now.Add(time.Second)
	testkit.Require(t, model.EdgeNetworkWitnessMatches(next, witness), "actual renewed-bundle witness cannot bind a subsequent matching measurement")
}

func TestNetworkWitnessBudgetBoundedAndRecovers(t *testing.T) {
	var state Observer
	now := time.Now().UTC()
	reserve := func(edgeID string, at time.Time) bool {
		sample, _ := networkWitnessFixture(at)
		sample.EdgeID = edgeID
		_, ok := state.selectSample(model.EdgeNode{ID: edgeID, EdgeGroupID: sample.EdgeGroupID}, []model.EdgeNetworkSample{sample}, at)
		return ok
	}
	for _, edgeID := range []string{"a", "b", "c", "d"} {
		testkit.Require(t, reserve(edgeID, now), "initial reservation rejected")
	}
	testkit.Require(t, !(reserve("e", now) || reserve("a", now.Add(30*time.Second))), "probe budget exceeded")
	state.release()
	testkit.Require(t, reserve("e", now), "probe slot leaked")
	state.release()
	testkit.Require(t, reserve("a", now.Add(time.Minute)), "probe cooldown never recovered")
}

func TestNetworkWitnessSelectionKeepsFreshExactSamplesAndBounds(t *testing.T) {
	now := time.Now().UTC()
	for _, test := range []struct {
		name string
		edit func(*model.EdgeNetworkSample)
	}{
		{"foreign_node", func(sample *model.EdgeNetworkSample) { sample.EdgeID = "edge-other" }},
		{"foreign_group", func(sample *model.EdgeNetworkSample) { sample.EdgeGroupID = "group-other" }},
		{"stale", func(sample *model.EdgeNetworkSample) { sample.ObservedAt = now.Add(-91 * time.Second) }},
		{"future", func(sample *model.EdgeNetworkSample) { sample.ObservedAt = now.Add(time.Second) }},
		{"invalid", func(sample *model.EdgeNetworkSample) { sample.RouteDigest = "untrusted" }},
		{"unknown_source", func(sample *model.EdgeNetworkSample) { sample.Source = "unknown" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			var state Observer
			sample, _ := networkWitnessFixture(now)
			node := model.EdgeNode{ID: sample.EdgeID, EdgeGroupID: sample.EdgeGroupID}
			test.edit(&sample)
			if _, ok := state.selectSample(node, []model.EdgeNetworkSample{sample}, now); ok || state.inFlight != 0 || len(state.last) != 0 {
				t.Fatal("invalid sample reserved observation budget")
			}
		})
	}
	var state Observer
	sample, _ := networkWitnessFixture(now)
	node := model.EdgeNode{ID: sample.EdgeID, EdgeGroupID: sample.EdgeGroupID}
	older := sample
	older.ID, older.BundleVersion, older.ObservedAt = "sample-older", "old-bundle", now.Add(-time.Minute)
	selected, ok := state.selectSample(node, []model.EdgeNetworkSample{older, sample}, now)
	testkit.Require(t, !(!ok || selected.ID != sample.ID || selected.BundleVersion != sample.BundleVersion), "rotation replaced the newest actual route sample")
	state.release()
	state.mu.Lock()
	if _, ok := state.selectSample(node, []model.EdgeNetworkSample{sample}, now); ok {
		t.Fatal("observer must not block while state is busy")
	}
	state.mu.Unlock()
	state.last = map[string]networkRouteWitnessCursor{}
	for index := 0; index < 256; index++ {
		state.last[fmt.Sprintf("edge-%d", index)] = networkRouteWitnessCursor{at: now}
	}
	if _, ok := state.selectSample(node, []model.EdgeNetworkSample{sample}, now); ok || len(state.last) != 256 {
		t.Fatal("cursor memory bound exceeded")
	}
	sample.ObservedAt = now.Add(10 * time.Minute)
	if _, ok := state.selectSample(node, []model.EdgeNetworkSample{sample}, sample.ObservedAt); !ok || len(state.last) != 1 {
		t.Fatal("idle cursors never expire")
	}
}

func TestNetworkWitnessRotationDoesNotStarveLessRecentRoutes(t *testing.T) {
	var state Observer
	now := time.Now().UTC()
	counts := map[string]int{}
	for interval := 0; interval < 6; interval++ {
		at := now.Add(time.Duration(interval) * time.Minute)
		hot, _ := networkWitnessFixture(at)
		hot.Hostname = "hot.example.test"
		quiet := hot
		quiet.Hostname, quiet.ObservedAt = "quiet.example.test", at.Add(-30*time.Second)
		sample, ok := state.selectSample(model.EdgeNode{ID: hot.EdgeID, EdgeGroupID: hot.EdgeGroupID}, []model.EdgeNetworkSample{quiet, hot}, at)
		testkit.Require(t, ok, "eligible sample not scheduled")
		counts[sample.Hostname]++
		state.release()
	}
	testkit.Requiref(t, !(counts["hot.example.test"] != 3 || counts["quiet.example.test"] != 3), "freshest route starves an eligible lower-traffic route: %v", counts)
}

func TestNetworkWitnessReservesControlledProbeShareWithoutIncreasingBudget(t *testing.T) {
	var state Observer
	now := time.Now().UTC()
	counts := map[string]int{}
	for interval := 0; interval < 12; interval++ {
		at := now.Add(time.Duration(interval) * time.Minute)
		sample, _ := networkWitnessFixture(at)
		sample.Source, sample.Hostname = "service_endpoint_tcp_probe_v1", "probe.example.test"
		failed := false
		sample.ServiceConnectFailed = &failed
		samples := []model.EdgeNetworkSample{sample}
		for host := 0; host < 12; host++ {
			passive, _ := networkWitnessFixture(at)
			passive.ID, passive.Hostname = fmt.Sprintf("passive-%d", host), fmt.Sprintf("busy-%02d.example.test", host)
			samples = append(samples, passive)
		}
		node := model.EdgeNode{ID: sample.EdgeID, EdgeGroupID: sample.EdgeGroupID}
		selected, ok := state.selectSample(node, samples, at)
		testkit.Require(t, !(!ok || interval%2 == 0 && selected.Source != "service_endpoint_tcp_probe_v1" || interval%2 == 1 && selected.Source == "service_endpoint_tcp_probe_v1"), "controlled probe or passive rotation starved", interval, selected)
		counts[selected.Hostname]++
		state.release()
		if _, ok := state.selectSample(node, samples, at.Add(30*time.Second)); ok {
			t.Fatal("reserved share increased the per-node probe budget")
		}
	}
	testkit.Require(t, !(counts["probe.example.test"] != 6 || len(counts) != 7), "two queues did not retain independent progress", counts)
}
