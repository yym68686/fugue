package dnsserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/routeprobe"
	"fugue/internal/testkit"
)

func TestDNSRefreshQueueProtectsCoverageAndBoundedRenewal(t *testing.T) {
	now := time.Now().UTC()
	plan := &platformconfig.DNSReadinessPlan{}
	// First two indices are explicit blockers. Index 5 expires exactly at
	// the sweep horizon and 6 carries a negative observation, not coverage.
	previous := map[string]dnsReadinessFact{}
	for i := 0; i < 10; i++ {
		id := fmt.Sprint(i)
		plan.Probes = append(plan.Probes, platformconfig.DNSReadinessProbe{ID: id})
		if i < 7 {
			fact := dnsReadinessFact{Ready: i != 6, Proof: routeprobe.Proof{ValidUntil: now.Add(time.Minute)}}
			if i == 5 {
				fact.Proof.ValidUntil = now
			}
			previous[id] = fact
		}
	}
	indices := []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}
	priority := map[int]int{0: 1, 1: 2}
	balanceDNSRefreshQueue(indices, priority, plan, previous, now)
	testkit.Requiref(t, slices.Equal(indices, []int{0, 1, 5, 6, 2, 7, 8, 3, 9, 4}), "lost prefix, coverage, renewal, or stable tail: %v", indices)
	before := slices.Clone(indices)
	for _, cache := range []map[string]dnsReadinessFact{nil, previous} {
		balanceDNSRefreshQueue(indices, priority, plan, cache, now.Add(time.Hour))
		testkit.Require(t, slices.Equal(indices, before), "cold or expired evidence changed ordinary ordering")
	}
}

func TestTruncatedDNSSweepAttemptsUncoveredRoutesAndDoesNotCountOldProofs(t *testing.T) {
	plan := &platformconfig.DNSReadinessPlan{}
	policy := &platformconfig.DNSReadinessPolicy{ProbeIntervalSeconds: 30, ProbeTimeoutSeconds: 5, FactFreshnessSeconds: 120, MaxConcurrency: 1}
	prev := map[string]dnsReadinessFact{}
	now := time.Now().UTC()
	for i := range 9 {
		id := fmt.Sprint(i)
		plan.Probes = append(plan.Probes, platformconfig.DNSReadinessProbe{ID: id, Hostname: id, Address: "192.0.2.1"})
		if i < 6 {
			prev[id] = dnsReadinessFact{ProbeID: id, Ready: true, Proof: routeprobe.Proof{ValidUntil: now.Add(45 * time.Second)}}
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var attempted []string
	scheduler := &dnsReadinessScheduler{}
	results := scheduler.collectWindow(ctx, plan, policy, func(_ context.Context, host, _, _, _ string, _ time.Duration) (routeprobe.Proof, error) {
		attempted = append(attempted, host)
		if len(attempted) == 3 {
			cancel()
		}
		return routeprobe.Proof{}, errors.New("no authenticated observation")
	}, nil, prev, false)
	testkit.Requiref(t, slices.Equal(attempted, []string{"6", "7", "0"}), "partial sweep lost uncovered work or starved renewal: %v", attempted)
	for _, fact := range results {
		testkit.Requiref(t, !(fact.Ready || (!slices.Contains(attempted, fact.ProbeID) && fact.Reason != "not_observed")), "scheduling alone produced evidence for %q", fact.ProbeID)
	}
}

func TestDNSReadinessBlackholeDoesNotStarveHealthyRoutes(t *testing.T) {
	plan := &platformconfig.DNSReadinessPlan{}
	for index := 0; index < 671; index++ {
		address := "192.0.2.1"
		if index >= 171 {
			address = fmt.Sprintf("192.0.2.%d", 2+index%3)
		}
		plan.Probes = append(plan.Probes, platformconfig.DNSReadinessProbe{ID: fmt.Sprint(index), Hostname: fmt.Sprintf("route-%d.example.test", index), Address: address})
	}
	policy := &platformconfig.DNSReadinessPolicy{ProbeIntervalSeconds: 30, ProbeTimeoutSeconds: 5, FactFreshnessSeconds: 120, MaxConcurrency: 8, MaxProbes: 4096}
	var active, peak, healthy atomic.Int32
	started := time.Now()
	facts := collectDNSReadinessFacts(context.Background(), plan, policy, func(ctx context.Context, _, _, address, _ string, timeout time.Duration) (routeprobe.Proof, error) {
		count := active.Add(1)
		defer active.Add(-1)
		for previous := peak.Load(); count > previous; previous = peak.Load() {
			if peak.CompareAndSwap(previous, count) {
				break
			}
		}
		delay := 200 * time.Millisecond
		if address == "192.0.2.1" {
			delay = timeout
		}
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return routeprobe.Proof{}, ctx.Err()
		case <-timer.C:
		}
		if address == "192.0.2.1" {
			return routeprobe.Proof{}, errors.Join(routeprobe.ErrConnectionUnavailable, routeprobe.ErrUnavailable)
		}
		healthy.Add(1)
		return routeprobe.Proof{}, errors.New("synthetic route rejection")
	})
	if healthy.Load() != 500 || peak.Load() > 8 || time.Since(started) >= 30*time.Second {
		t.Fatalf("healthy routes starved: completed=%d peak=%d duration=%s", healthy.Load(), peak.Load(), time.Since(started))
	}
	for _, fact := range facts[171:] {
		testkit.Require(t, !(fact.Reason != "probe_failed" || fact.Ready), "route observation missing or fabricated", fact)
	}
}

func TestDNSReadinessPartialTimeoutsDoNotStarveAnotherTarget(t *testing.T) {
	plan := &platformconfig.DNSReadinessPlan{}
	for i := 0; i < 30; i++ {
		address := "192.0.2.1"
		if i >= 24 {
			address = "192.0.2.2"
		}
		plan.Probes = append(plan.Probes, platformconfig.DNSReadinessProbe{ID: fmt.Sprint(i), Address: address})
	}
	policy := &platformconfig.DNSReadinessPolicy{ProbeIntervalSeconds: 2, ProbeTimeoutSeconds: 1, MaxConcurrency: 4}
	var slow, healthy atomic.Int32
	started := time.Now()
	collectDNSReadinessFacts(context.Background(), plan, policy, func(ctx context.Context, _, _, address, _ string, timeout time.Duration) (routeprobe.Proof, error) {
		if address == "192.0.2.2" {
			healthy.Add(1)
			return routeprobe.Proof{}, errors.New("synthetic application response")
		}
		// This target remains connected and occasionally responds promptly.
		// Read timeouts do not carry the connection-unavailable backoff flag.
		if slow.Add(1)%3 == 0 {
			return routeprobe.Proof{}, errors.New("synthetic application response")
		}
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
		return routeprobe.Proof{}, routeprobe.ErrUnavailable
	})
	if healthy.Load() != 6 || slow.Load() < 3 || time.Since(started) >= 3*time.Second {
		t.Fatal("partially responsive target monopolized observation window", healthy.Load(), slow.Load(), time.Since(started))
	}
}

func TestDNSReadinessReusesCapacityAfterAnotherTargetCompletes(t *testing.T) {
	plan := &platformconfig.DNSReadinessPlan{Probes: []platformconfig.DNSReadinessProbe{{ID: "fast", Address: "192.0.2.1"}}}
	for index := 0; index < 8; index++ {
		plan.Probes = append(plan.Probes, platformconfig.DNSReadinessProbe{ID: fmt.Sprint(index), Address: "192.0.2.2"})
	}
	policy := &platformconfig.DNSReadinessPolicy{ProbeIntervalSeconds: 30, ProbeTimeoutSeconds: 1, MaxConcurrency: 8}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	gate := make(chan struct{})
	var entered atomic.Int32
	collectDNSReadinessFacts(ctx, plan, policy, func(ctx context.Context, _, _, address, _ string, _ time.Duration) (routeprobe.Proof, error) {
		if address == "192.0.2.2" {
			if entered.Add(1) == 8 {
				close(gate)
			}
			select {
			case <-ctx.Done():
			case <-gate:
			}
		}
		return routeprobe.Proof{}, errors.New("synthetic rejection")
	})
	if ctx.Err() != nil || entered.Load() != 8 {
		t.Fatal("completed target kept capacity reserved", entered.Load())
	}
}

func TestDNSReadinessRetainsBoundedNonSensitiveFailureObservations(t *testing.T) {
	plan, policy := readinessTestPlan()
	path := filepath.Join(t.TempDir(), "cache")
	scheduler := (&dnsReadinessScheduler{}).bind(model.PlatformConsumerAssignment{FencingToken: 1}, nil, path)
	probe := func(context.Context, string, string, string, string, time.Duration) (routeprobe.Proof, error) {
		return routeprobe.Proof{}, errors.New("https://private.example.test private-token")
	}
	for cycle := 0; cycle < 10; cycle++ {
		collectDNSReadinessFacts(context.Background(), &plan, &policy, probe, scheduler)
	}
	raw, err := os.ReadFile(path + ".probe-observations.json")
	testkit.Require(t, !(err != nil || strings.Contains(string(raw), "private")), "failure diagnostics missing or containing upstream details", err)
	var observations []map[string]any
	testkit.Require(t, !(json.Unmarshal(raw, &observations) != nil || len(observations) != 8), "failure history is not bounded")
	stat, err := os.Stat(path + ".probe-observations.json")
	testkit.Require(t, !(err != nil || stat.Mode().Perm() != 0600), "failure observation permissions are not private", err)
	scheduler.path = path + "/unwritable/observation.json"
	mustNoErr(t, os.WriteFile(path, []byte("block directory creation"), 0600))
	facts := collectDNSReadinessFacts(context.Background(), &plan, &policy, probe, scheduler)
	for _, fact := range facts {
		testkit.Require(t, !(fact.Ready || fact.Reason != "probe_failed"), "diagnostic persistence failure changed runtime facts", fact)
	}
}

func TestDNSReadinessProgressSurvivesShortObservationWindows(t *testing.T) {
	plan := &platformconfig.DNSReadinessPlan{}
	for index := 0; index < 4; index++ {
		plan.Probes = append(plan.Probes, platformconfig.DNSReadinessProbe{ID: fmt.Sprint(index), Hostname: fmt.Sprint(index), Address: "192.0.2.1"})
	}
	policy := &platformconfig.DNSReadinessPolicy{ProbeIntervalSeconds: 30, ProbeTimeoutSeconds: 5, MaxConcurrency: 1}
	scheduler := &dnsReadinessScheduler{}
	seen := map[string]int{}
	var mutex sync.Mutex
	for cycle := 0; cycle < 4; cycle++ {
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
		collectDNSReadinessFacts(ctx, plan, policy, func(ctx context.Context, host, _, _, _ string, _ time.Duration) (routeprobe.Proof, error) {
			mutex.Lock()
			seen[host]++
			mutex.Unlock()
			<-ctx.Done()
			return routeprobe.Proof{}, routeprobe.ErrUnavailable
		}, scheduler)
		cancel()
	}
	for _, requirement := range plan.Probes {
		testkit.Require(t, seen[requirement.Hostname] == 1, "repeated queue head starved another requirement", seen)
	}
}

func TestDNSProbeSweepDeadlineDoesNotEraseLiveRecoveryHistory(t *testing.T) {
	plan, policy := readinessTestPlan()
	plan.Probes = plan.Probes[:1]
	requirement := plan.Probes[0]
	availability := &model.DNSAvailabilityPolicy{Version: model.DNSAvailabilityVersion, OrderedEdgeIDs: []string{requirement.EdgeID}, RecoverySuccesses: 3, RecoveryMinSeconds: 30}
	scheduler := &dnsReadinessScheduler{}
	positiveAt := func(at time.Time) routeprobe.Proof {
		return routeprobe.Proof{Version: "serving", Digest: requirement.RouteDigest, EdgeID: requirement.EdgeID,
			GroupID: requirement.EdgeGroupID, CheckedAt: at, ValidUntil: at.Add(45 * time.Second)}
	}
	now := time.Now().UTC()
	for _, offset := range []time.Duration{-40 * time.Second, -20 * time.Second} {
		at := now.Add(offset)
		fact := dnsReadinessFact{ProbeID: requirement.ID, Ready: true, Proof: positiveAt(at)}
		scheduler.observeProbeHistory(&fact, &policy, at)
	}
	positive := func(context.Context, string, string, string, string, time.Duration) (routeprobe.Proof, error) {
		return positiveAt(time.Now().UTC()), nil
	}
	previous := scheduler.collect(context.Background(), &plan, &policy, positive)
	expiry := previous[0].Proof.ValidUntil
	testkit.Require(t, dnsAvailabilityRecovered(availability, previous[0], time.Minute, time.Now()), "fixture does not have mature recovery history")
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	budget := scheduler.collect(ctx, &plan, &policy, func(ctx context.Context, _, _, _, _ string, _ time.Duration) (routeprobe.Proof, error) {
		<-ctx.Done()
		return routeprobe.Proof{}, errors.Join(routeprobe.ErrUnavailable, ctx.Err())
	})
	testkit.Require(t, !(budget[0].Ready || budget[0].Reason != "not_observed" || !scheduler.expires[requirement.ID].Equal(expiry)), "sweep budget was mistaken for a new proof or an endpoint failure", budget)
	retained := retainValidDNSReadinessFacts(&plan, &policy, previous, budget, time.Now())
	testkit.Require(t, !(!retained[0].Proof.ValidUntil.Equal(expiry) || !dnsAvailabilityRecovered(availability, retained[0], time.Minute, time.Now())), "local budget loss displaced valid recovery history", retained)
	if expired := retainValidDNSReadinessFacts(&plan, &policy, previous, budget, expiry); expired[0].Ready {
		t.Fatal("sweep budget extended a proof beyond its original deadline", expired)
	}
	if renewed := scheduler.collect(context.Background(), &plan, &policy, positive); !dnsAvailabilityRecovered(availability, renewed[0], time.Minute, time.Now()) {
		t.Fatal("sweep budget reset the shared history", renewed)
	}
	failed := scheduler.collect(context.Background(), &plan, &policy, func(context.Context, string, string, string, string, time.Duration) (routeprobe.Proof, error) {
		return routeprobe.Proof{}, errors.Join(routeprobe.ErrUnavailable, context.DeadlineExceeded)
	})
	testkit.Require(t, failed[0].Reason == "probe_unavailable", "endpoint timeout was discarded as a local budget loss", failed)
	if renewed := scheduler.collect(context.Background(), &plan, &policy, positive); dnsAvailabilityRecovered(availability, renewed[0], time.Minute, time.Now()) {
		t.Fatal("real endpoint timeout did not restart recovery", renewed)
	}
}

func TestDNSReadinessRenewsBeforeMeasuredSweepGap(t *testing.T) {
	plan := &platformconfig.DNSReadinessPlan{Probes: []platformconfig.DNSReadinessProbe{
		{ID: "unobserved", Hostname: "new", Address: "192.0.2.1"},
		{ID: "serving", Hostname: "serving", Address: "192.0.2.1"},
	}}
	policy := &platformconfig.DNSReadinessPolicy{ProbeIntervalSeconds: 30, FactFreshnessSeconds: 120, MaxConcurrency: 1}
	scheduler := &dnsReadinessScheduler{}
	checked := time.Now().UTC()
	until := checked.Add(85 * time.Second)
	scheduler.collect(t.Context(), plan, policy, func(_ context.Context, host, _, _, _ string, _ time.Duration) (routeprobe.Proof, error) {
		if host == "new" {
			return routeprobe.Proof{}, errors.New("no current proof")
		}
		return routeprobe.Proof{Version: "v1", CheckedAt: checked, ValidUntil: until}, nil
	})
	// The 30s sweep plus slow control-plane calls made the real spacing
	// 70s. A valid 85s lease would miss the old fixed 60s lookahead.
	scheduler.lastStarted = checked.Add(-70 * time.Second)
	delete(scheduler.attempts, "unobserved")
	probeFirst := func(err error) string {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var first string
		scheduler.collect(ctx, plan, policy, func(_ context.Context, host, _, _, _ string, _ time.Duration) (routeprobe.Proof, error) {
			first = host
			cancel()
			return routeprobe.Proof{}, err
		})
		return first
	}
	if first := probeFirst(routeprobe.ErrUnavailable); first != "serving" || !scheduler.expires["serving"].Equal(until) {
		t.Fatal("long scan gap or transient timeout displaced the valid serving lease", first, scheduler.expires)
	}
	scheduler.lastStarted = checked.Add(-70 * time.Second)
	if first := probeFirst(errors.New("explicit negative response")); first != "serving" || !scheduler.expires["serving"].IsZero() {
		t.Fatal("negative evidence retained an old scheduling deadline", first, scheduler.expires)
	}
}

func TestDNSReadinessBackoffIsConnectionScopedAndAssignmentBound(t *testing.T) {
	plan, policy := readinessTestPlan()
	scheduler := &dnsReadinessScheduler{}
	assignment := model.PlatformConsumerAssignment{FencingToken: 1}
	var unavailable atomic.Int32
	probe := func(_ context.Context, _, _, address, _ string, _ time.Duration) (routeprobe.Proof, error) {
		if address == plan.Probes[0].Address {
			unavailable.Add(1)
			return routeprobe.Proof{}, errors.Join(routeprobe.ErrConnectionUnavailable, routeprobe.ErrUnavailable)
		}
		return routeprobe.Proof{}, errors.New("route rejected")
	}
	collectDNSReadinessFacts(context.Background(), &plan, &policy, probe, scheduler.bind(assignment, nil))
	first := unavailable.Load()
	testkit.Require(t, !(first < 1 || first > int32(policy.MaxConcurrency)), "failed physical target exceeded bounded in-flight attempts", first)
	facts := collectDNSReadinessFacts(context.Background(), &plan, &policy, probe, scheduler.bind(assignment, nil))
	testkit.Require(t, !(unavailable.Load() != first || facts[2].Reason != "probe_failed" || facts[3].Reason != "probe_failed"), "backoff failed or route rejection disabled a different hostname", facts)
	assignment.FencingToken++
	collectDNSReadinessFacts(context.Background(), &plan, &policy, probe, scheduler.bind(assignment, nil))
	testkit.Require(t, !(unavailable.Load() <= first || unavailable.Load() > first+int32(policy.MaxConcurrency)), "new assignment inherited old scheduling state")
	scheduler.targets[plan.Probes[0].Address] = dnsProbeTargetState{retryAt: time.Now().Add(-time.Second), failures: 4}
	var recovered atomic.Int32
	collectDNSReadinessFacts(context.Background(), &plan, &policy, func(context.Context, string, string, string, string, time.Duration) (routeprobe.Proof, error) {
		recovered.Add(1)
		return routeprobe.Proof{}, errors.New("reachable route rejected")
	}, scheduler)
	testkit.Require(t, !(recovered.Load() != 4 || scheduler.targets[plan.Probes[0].Address].failures != 0), "recovered connection did not resume independent route checks")
}

func TestDNSReadinessRefreshPrioritizesExpiryWithoutStarvingUnobservedOrAgedWork(t *testing.T) {
	plan := &platformconfig.DNSReadinessPlan{Probes: []platformconfig.DNSReadinessProbe{
		{ID: "comfortable", Hostname: "comfortable.example.test", Address: "192.0.2.1"},
		{ID: "expiring", Hostname: "expiring.example.test", Address: "192.0.2.1"},
		{ID: "waiting", Hostname: "waiting.example.test", Address: "192.0.2.1"},
	}}
	policy := &platformconfig.DNSReadinessPolicy{ProbeIntervalSeconds: 30, ProbeTimeoutSeconds: 5, MaxConcurrency: 1}
	for _, scenario := range []string{"expiry", "never observed", "aged"} {
		t.Run(scenario, func(t *testing.T) {
			scheduler := &dnsReadinessScheduler{}
			scheduler.collect(context.Background(), plan, policy, func(context.Context, string, string, string, string, time.Duration) (routeprobe.Proof, error) {
				return routeprobe.Proof{}, errors.New("synthetic rejection")
			})
			now := time.Now()
			for _, requirement := range plan.Probes {
				scheduler.attempts[requirement.ID] = now.Add(-time.Second)
				scheduler.expires[requirement.ID] = now.Add(2 * time.Minute)
			}
			want := "expiring.example.test"
			if scenario == "never observed" {
				delete(scheduler.attempts, "waiting")
				want = "waiting.example.test"
			}
			if scenario == "aged" {
				scheduler.attempts["waiting"] = now.Add(-time.Minute)
				want = "waiting.example.test"
			}
			if scenario == "expiry" {
				scheduler.expires["expiring"] = now.Add(5 * time.Second)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			first := ""
			scheduler.collect(ctx, plan, policy, func(_ context.Context, hostname, _, _, _ string, _ time.Duration) (routeprobe.Proof, error) {
				first = hostname
				cancel()
				return routeprobe.Proof{}, errors.New("synthetic rejection")
			})
			testkit.Require(t, first == want, "expiry scheduling lost bounded fairness", scenario, first, want)
		})
	}
}

func TestDNSReadinessRefreshesProofNearExpiryBeforeUnobservedRoutes(t *testing.T) {
	started := time.Now().UTC()
	plan := &platformconfig.DNSReadinessPlan{Probes: []platformconfig.DNSReadinessProbe{
		{ID: "unobserved", Hostname: "unobserved.example.test", Address: "192.0.2.1"},
		{ID: "primary", Hostname: "primary.example.test", Address: "192.0.2.1"},
		{ID: "comfortable", Hostname: "comfortable.example.test", Address: "192.0.2.1"},
	}}
	policy := &platformconfig.DNSReadinessPolicy{ProbeIntervalSeconds: 30, ProbeTimeoutSeconds: 5, MaxConcurrency: 1}
	scheduler := &dnsReadinessScheduler{targets: map[string]dnsProbeTargetState{}}
	scheduler.digest, _ = platformconfig.Digest(struct {
		Scope  string
		Plan   *platformconfig.DNSReadinessPlan
		Policy *platformconfig.DNSReadinessPolicy
	}{scheduler.scope, plan, policy})
	scheduler.attempts = map[string]time.Time{
		"primary":     started.Add(-110 * time.Second),
		"comfortable": started.Add(-20 * time.Second),
	}
	scheduler.expires = map[string]time.Time{
		"primary":     started.Add(10 * time.Second),
		"comfortable": started.Add(10 * time.Minute),
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := ""
	scheduler.collect(ctx, plan, policy, func(_ context.Context, hostname, _, _, _ string, _ time.Duration) (routeprobe.Proof, error) {
		first = hostname
		cancel()
		return routeprobe.Proof{}, errors.New("synthetic probe")
	})
	testkit.Requiref(t, first == "primary.example.test", "readiness scheduler spent its bounded window before refreshing the expiring primary: got %q", first)
}

func TestDNSReadinessReportsBudgetExhaustionAndBindsEveryFactToSweep(t *testing.T) {
	plan := &platformconfig.DNSReadinessPlan{}
	for index := 0; index < 8; index++ {
		plan.Probes = append(plan.Probes, platformconfig.DNSReadinessProbe{ID: fmt.Sprint(index), Address: fmt.Sprintf("192.0.2.%d", 1+index%2)})
	}
	policy := &platformconfig.DNSReadinessPolicy{ProbeIntervalSeconds: 30, ProbeTimeoutSeconds: 5, MaxConcurrency: 2}
	path := filepath.Join(t.TempDir(), "cache")
	scheduler := (&dnsReadinessScheduler{}).bind(model.PlatformConsumerAssignment{FencingToken: 1}, nil, path)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	facts := scheduler.collect(ctx, plan, policy, func(ctx context.Context, _, _, _, _ string, _ time.Duration) (routeprobe.Proof, error) {
		<-ctx.Done()
		return routeprobe.Proof{}, ctx.Err()
	})
	raw, err := os.ReadFile(path + ".probe-observations.json")
	mustNoErr(t, err)
	var observations []struct {
		ObservationID   string `json:"observation_id"`
		BudgetExhausted bool   `json:"budget_exhausted"`
		Unobserved      int    `json:"unobserved"`
	}
	testkit.Require(t, !(json.Unmarshal(raw, &observations) != nil || len(observations) != 1 || !observations[0].BudgetExhausted || observations[0].Unobserved != 6 || observations[0].ObservationID == ""), "bounded exhaustion has no explicit causal observation", string(raw))
	for _, fact := range facts {
		testkit.Require(t, !(fact.Ready || fact.ObservationID != observations[0].ObservationID), "diagnostic sweep fabricated readiness or lost fact association", fact)
	}
}
