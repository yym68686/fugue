package agentedge

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/routeprobe"
	"fugue/internal/testkit"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func controlFixture(t *testing.T) (*Control, Grant, ed25519.PrivateKey, TrustKeyring, *time.Time) {
	t.Helper()
	g, private, keys, now := grantFixture(t)
	delta := time.Now().UTC().Sub(now)
	now = now.Add(delta)
	g.IssuedAt = g.IssuedAt.Add(delta)
	g.ValidUntil = g.ValidUntil.Add(delta)
	g.PolicyReference.PublishedAt = g.PolicyReference.PublishedAt.Add(delta)
	for i := range g.Candidates {
		g.Candidates[i].Publication.PublishedAt = g.Candidates[i].Publication.PublishedAt.Add(delta)
		g.Candidates[i].EvidenceObservedAt = g.Candidates[i].EvidenceObservedAt.Add(delta)
		g.Candidates[i].EvidenceValidUntil = g.Candidates[i].EvidenceValidUntil.Add(delta)
	}
	g.MinDistinctCells = 1
	g.MinDistinctDomains = map[string]int{"host": 1}
	g.Mode = "shadow"
	anchor := keys["key-one"]
	anchor.NotBefore = anchor.NotBefore.Add(delta)
	anchor.NotAfter = anchor.NotAfter.Add(delta)
	ring := TrustKeyring{Schema: TrustKeyringSchema, Generation: 1, Keys: []PublicKeyConfig{{KeyID: "key-one", PublicKey: base64.RawURLEncoding.EncodeToString(anchor.PublicKey), NotBefore: anchor.NotBefore, NotAfter: anchor.NotAfter}}}
	dir := t.TempDir()
	trustPath := filepath.Join(dir, "trust.json")
	writeControlTrust(t, trustPath, ring)
	m := testkit.Must(NewControl(ControlOptions{Audience: g.Audience, Origin: g.Origin, RuntimeKey: "synthetic-runtime-token", TrustFile: trustPath, CheckpointFile: filepath.Join(dir, "checkpoint.json")}))(t)
	m.now = func() time.Time { return now }
	m.fetch = func(context.Context, string) ([]byte, error) { return encodeGrant(t, g, private), nil }
	m.probe = func(_ context.Context, _ Grant, c Candidate) Measurement {
		return Measurement{EdgeID: c.EdgeID, Address: c.Address, Success: true, Latency: time.Millisecond}
	}
	t.Cleanup(m.Close)
	return m, g, private, ring, &now
}

func writeControlTrust(t *testing.T, path string, ring TrustKeyring) {
	t.Helper()
	raw := testkit.Must(json.Marshal(ring))(t)
	testkit.NoErr(t, os.WriteFile(path, raw, 0600))
}

func activateControl(t *testing.T, m *Control, g Grant, private ed25519.PrivateKey, now *time.Time) Grant {
	t.Helper()
	*now = now.Add(10 * time.Second)
	g.IssuedAt = *now
	g.Mode = "active"
	g.PolicyReference.ArtifactID = "policy-active"
	g.PolicyReference.ReleaseID = "policy-release-active"
	g.PolicyReference.PublishedAt = *now
	g.PolicyReference.FencingToken++
	m.fetch = func(context.Context, string) ([]byte, error) { return encodeGrant(t, g, private), nil }
	m.refreshAt = time.Time{}
	testkit.NoErr(t, m.Step(context.Background()))
	return g
}

func TestControlShadowActivationRestartAndExpiredGrantNeverFallback(t *testing.T) {
	m, g, private, _, now := controlFixture(t)
	legacy := &http.Client{}
	testkit.NoErr(t, m.Step(context.Background()))
	testkit.Require(t, !(m.HTTPClient(legacy) != legacy || m.Status().Activated || m.Status().Primary == ""), "shadow mode changed request transport or failed to measure")
	g = activateControl(t, m, g, private, now)
	testkit.Require(t, !(m.HTTPClient(legacy) == legacy || !m.Status().Activated || m.Status().Primary == ""), "active permission failed to select measured transport")
	restarted, err := NewControl(m.options)
	testkit.NoErr(t, err)
	defer restarted.Close()
	restarted.now = func() time.Time { return *now }
	testkit.Require(t, !(restarted.HTTPClient(legacy) == legacy || restarted.Status().Primary != ""), "restart erased activation or revived old measurements")
	restarted.fetch = func(context.Context, string) ([]byte, error) { return nil, errors.New("offline") }
	restarted.probe = m.probe
	if err = restarted.Step(context.Background()); err == nil || restarted.Status().Primary == "" {
		t.Fatal("original unexpired LKG did not permit fresh measurements during acquisition outage", err)
	}
	*now = g.ValidUntil
	if err = restarted.Step(context.Background()); err == nil || restarted.Status().Primary != "" || restarted.HTTPClient(legacy) == legacy {
		t.Fatal("expired cached grant regained native authority", err)
	}
}

func TestControlRevocationAndTrustRollbackSurviveRestart(t *testing.T) {
	m, g, private, ring, now := controlFixture(t)
	testkit.NoErr(t, m.Step(context.Background()))
	activateControl(t, m, g, private, now)
	old := ring
	ring.Keys = append([]PublicKeyConfig(nil), ring.Keys...)
	ring.Generation = 2
	ring.Keys[0].Revoked = true
	writeControlTrust(t, m.options.TrustFile, ring)
	if err := m.Step(context.Background()); err == nil || m.Status().Primary != "" || m.Status().TrustGeneration != 2 {
		t.Fatal("revocation retained selected request authority", err)
	}
	writeControlTrust(t, m.options.TrustFile, old)
	restarted, err := NewControl(m.options)
	testkit.NoErr(t, err)
	defer restarted.Close()
	restarted.now = func() time.Time { return *now }
	restarted.fetch = m.fetch
	restarted.probe = m.probe
	if err = restarted.Step(context.Background()); err == nil || restarted.Status().TrustGeneration != 2 || restarted.Status().Primary != "" {
		t.Fatal("stale projected trust undid persisted revocation", err)
	}
	testkit.NoErr(t, os.WriteFile(m.options.TrustFile, []byte("corrupt"), 0600))
	if err = restarted.Step(context.Background()); err == nil || restarted.Status().TrustGeneration != 2 {
		t.Fatal("corrupt trust displaced positive configuration LKG", err)
	}
}

func TestControlPersistsAbsentCellWatermarksAndRejectsCorruptCheckpoint(t *testing.T) {
	m, g, private, _, now := controlFixture(t)
	testkit.NoErr(t, m.Step(context.Background()))
	*now = now.Add(10 * time.Second)
	g.IssuedAt = *now
	g.Candidates[0].Publication.ReleaseID = "cell-a-new"
	g.Candidates[0].Publication.PublishedAt = *now
	g.Candidates[0].Publication.FencingToken++
	testkit.NoErr(t, m.acceptGrant(encodeGrant(t, g, private)))
	previousCell := g.Candidates[0]
	*now = now.Add(time.Second)
	g.IssuedAt = *now
	g.Candidates = g.Candidates[1:]
	testkit.NoErr(t, m.acceptGrant(encodeGrant(t, g, private)))
	restarted := testkit.Must(NewControl(m.options))(t)
	defer restarted.Close()
	restarted.now = func() time.Time { return *now }
	*now = now.Add(time.Second)
	g.IssuedAt = *now
	previousCell.Publication.PublishedAt = previousCell.Publication.PublishedAt.Add(-time.Minute)
	previousCell.Publication.FencingToken--
	previousCell.Publication.ReleaseID = "old-cell-a"
	g.Candidates = append([]Candidate{previousCell}, g.Candidates...)
	testkit.Require(t, restarted.acceptGrant(encodeGrant(t, g, private)) != nil, "absent cell replay became valid after restart")
	testkit.NoErr(t, os.WriteFile(m.options.CheckpointFile, []byte(`{"activated":false}`), 0600))
	testkit.WantErr(t, testkit.Err(NewControl(m.options)), "corrupt checkpoint silently reset to native requests")
}

func TestControlDoesNotActivateBeforeDurableCheckpoint(t *testing.T) {
	m, g, private, _, now := controlFixture(t)
	testkit.NoErr(t, m.Step(context.Background()))
	g.Mode = "active"
	g.IssuedAt = now.Add(time.Second)
	*now = g.IssuedAt
	g.PolicyReference.PublishedAt = *now
	g.PolicyReference.FencingToken++
	g.PolicyReference.ReleaseID = "active-policy"
	m.options.CheckpointFile = filepath.Join(t.TempDir(), "missing", "checkpoint.json")
	if err := m.acceptGrant(encodeGrant(t, g, private)); err == nil || m.Status().Activated {
		t.Fatal("permission activated without durable replay protection", err)
	}
}

func TestAuthenticatedLocalDisqualificationSkipsTransientFailureThreshold(t *testing.T) {
	s, g, _, keys, now, digest := selectorFixture(t, false)
	testkit.NoErr(t, testkit.Err(s.Observe(measurementRound(g, digest, now, time.Millisecond, 2*time.Millisecond), keys, now)))
	at := now.Add(10 * time.Second)
	round := measurementRound(g, digest, at, 0, 2*time.Millisecond)
	round.Measurements[0].Disqualified = true
	choice, err := s.Observe(round, keys, at)
	testkit.Require(t, !(err != nil || choice.Primary.EdgeID != "edge-b" || !choice.Degraded), "authenticated negative evidence retained old Edge for hysteresis", choice, err)
}

func TestControlCheckpointNeverStoresRuntimeCredentials(t *testing.T) {
	m, _, _, _, _ := controlFixture(t)
	testkit.NoErr(t, m.Step(context.Background()))
	raw := testkit.Must(os.ReadFile(m.options.CheckpointFile))(t)
	testkit.Require(t, !(strings.Contains(string(raw), m.options.RuntimeKey) || strings.Contains(string(raw), "private_key")), "selection checkpoint persisted secret authority")
}

func TestControlMissingInitializedCheckpointFailsClosed(t *testing.T) {
	m, g, private, _, now := controlFixture(t)
	testkit.NoErr(t, m.Step(context.Background()))
	activateControl(t, m, g, private, now)
	testkit.NoErr(t, os.Remove(m.options.CheckpointFile))
	testkit.WantErr(t, testkit.Err(NewControl(m.options)), "removed checkpoint reset an activated Agent to native requests")
}

func TestControlStagesRenewalWithoutExposingAnUnmeasuredPermission(t *testing.T) {
	m, g, private, _, now := controlFixture(t)
	testkit.NoErr(t, m.Step(context.Background()))
	g = activateControl(t, m, g, private, now)
	old, err := m.selector.Current(m.currentKeys(), *now)
	testkit.NoErr(t, err)
	*now = now.Add(11 * time.Second)
	next := cloneGrant(g)
	next.IssuedAt = *now
	for i := range next.Candidates {
		next.Candidates[i].RouteDigests = []string{"sha256:" + strings.Repeat("b", 64)}
		next.Candidates[i].Publication.ReleaseID = "next-release"
		next.Candidates[i].Publication.PublishedAt = *now
		next.Candidates[i].Publication.FencingToken++
	}
	raw := encodeGrant(t, next, private)
	m.fetch = func(context.Context, string) ([]byte, error) { return raw, nil }
	m.refreshAt = time.Time{}
	entered, release := make(chan struct{}, len(next.Candidates)), make(chan struct{})
	m.probe = func(_ context.Context, _ Grant, c Candidate) Measurement {
		entered <- struct{}{}
		<-release
		return Measurement{EdgeID: c.EdgeID, Address: c.Address, Success: true, Latency: time.Millisecond}
	}
	done := make(chan error, 1)
	go func() { done <- m.Step(context.Background()) }()
	<-entered
	during, err := m.selector.Current(m.currentKeys(), *now)
	if err != nil || during.GrantDigest != old.GrantDigest {
		close(release)
		<-done
		t.Fatal("probing replacement displaced positive measured permission", during, err)
	}
	close(release)
	testkit.NoErr(t, <-done)
	after, err := m.selector.Current(m.currentKeys(), *now)
	testkit.Require(t, !(err != nil || after.GrantDigest == old.GrantDigest || after.Primary.EdgeID == ""), "atomic renewal did not publish fresh measurements with its grant", after, err)
	checkpoint, _, err := readCheckpoint(m.options.CheckpointFile, g.Audience, g.Origin)
	testkit.Require(t, !(err != nil || checkpoint.LastGrant.Digest != after.GrantDigest), "measured activation outran durable grant", err)
}

func TestFailedReplacementKeepsPositiveGrantOnlyToOriginalExpiry(t *testing.T) {
	m, g, private, _, now := controlFixture(t)
	testkit.NoErr(t, m.Step(context.Background()))
	g = activateControl(t, m, g, private, now)
	old, err := m.selector.Current(m.currentKeys(), *now)
	testkit.NoErr(t, err)
	*now = now.Add(time.Second)
	next := cloneGrant(g)
	next.IssuedAt = *now
	for i := range next.Candidates {
		next.Candidates[i].RouteDigests = []string{"sha256:" + strings.Repeat("b", 64)}
	}
	raw := encodeGrant(t, next, private)
	m.fetch = func(context.Context, string) ([]byte, error) { return raw, nil }
	m.refreshAt = time.Time{}
	m.probe = func(_ context.Context, _ Grant, c Candidate) Measurement {
		return Measurement{EdgeID: c.EdgeID, Address: c.Address}
	}
	testkit.Require(t, m.Step(context.Background()) != nil, "failed replacement appeared successful")
	current, err := m.selector.Current(m.currentKeys(), *now)
	testkit.Require(t, !(err != nil || current.GrantDigest != old.GrantDigest || current.ValidUntil != old.ValidUntil), "failed new probes revoked or renewed positive LKG", current, err)
	*now = old.ValidUntil
	testkit.WantErr(t, testkit.Err(m.selector.Current(m.currentKeys(), *now)), "failed replacement renewed old grant expiration")
}

func TestControlAcquisitionPreservesOriginAuthAndDoesNotFollowRedirects(t *testing.T) {
	m, g, private, _, _ := controlFixture(t)
	raw := encodeGrant(t, g, private)
	var redirect atomic.Bool
	server, roots := edgeTLSServer(t, "api.example.test", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Check(t, !(r.Host != "api.example.test" || r.TLS.ServerName != "api.example.test" || r.Header.Get("Authorization") != "Bearer synthetic-runtime-token" || r.URL.Path != "/v1/agent/edge-candidates" || r.Header.Get("X-Fugue-Agent-Current-Edge") != "edge-a"), "acquisition identity or continuity hint changed")
		if redirect.Load() {
			w.Header().Set("Location", "https://foreign.example.test/keyring")
			w.WriteHeader(307)
			return
		}
		w.Write(raw)
	}))
	transport := m.acquisition.Transport.(*http.Transport)
	transport.TLSClientConfig.RootCAs = roots
	transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if address != "api.example.test:443" {
			return nil, errors.New("acquisition escaped origin")
		}
		return (&net.Dialer{}).DialContext(ctx, network, strings.TrimPrefix(server.URL, "https://"))
	}
	got, err := m.fetchGrant(context.Background(), "edge-a")
	testkit.Require(t, !(err != nil || string(got) != string(raw)), "acquisition failed", err)
	redirect.Store(true)
	testkit.WantErr(t, testkit.Err(m.fetchGrant(context.Background(), "edge-a")), "acquisition followed a redirect")
}

func TestControlRecoversMissingStandbyOnProbeCadenceWithoutRenewingOldLease(t *testing.T) {
	m, g, private, _, now := controlFixture(t)
	g.ValidUntil = now.Add(90 * time.Second)
	for i := range g.Candidates {
		g.Candidates[i].EvidenceValidUntil = now.Add(120 * time.Second)
	}
	all := append([]Candidate(nil), g.Candidates...)
	g.Candidates = g.Candidates[:1]
	fetches := 0
	m.fetch = func(context.Context, string) ([]byte, error) {
		fetches++
		return encodeGrant(t, g, private), nil
	}
	if err := m.Step(context.Background()); err != nil || !m.Status().Degraded || m.Status().Primary == "" {
		t.Fatal("explicitly permitted single-cell grant failed", m.Status(), err)
	}
	deadline := m.refreshAt
	originalExpiry := m.Status().ValidUntil
	for i := 0; i < g.Policy.ProbeIntervalSeconds-1; i++ {
		*now = now.Add(time.Second)
		testkit.NoErr(t, m.Step(context.Background()))
	}
	testkit.Require(t, !(fetches != 1 || m.refreshAt != deadline || m.Status().ValidUntil != originalExpiry), "degraded retry spun, moved its deadline or renewed old evidence")
	*now = now.Add(time.Second)
	g.Candidates, g.IssuedAt = all, *now
	if err := m.Step(context.Background()); err != nil || fetches != 2 || m.Status().Degraded || len(m.Status().Standbys) != 1 {
		t.Fatal("standby did not rejoin on next probe cadence", m.Status(), err)
	}
}

func TestControlLocalProofRequiresExactAuthorityAndOriginalLease(t *testing.T) {
	m, g, _, _, now := controlFixture(t)
	c := g.Candidates[0]
	p := c.Publication
	base := routeprobe.Proof{Version: "proof-v1", Digest: c.RouteDigests[0], EdgeID: c.EdgeID, GroupID: p.ServingGroupID, CheckedAt: *now, ValidUntil: g.ValidUntil, TrafficRelease: &model.TrafficReleaseBinding{ReleaseSetID: p.ReleaseSetID, ReleaseSetDigest: p.ReleaseSetDigest, RouteArtifactID: p.RouteArtifactID, RouteArtifactDigest: p.RouteArtifactDigest, PolicyDigest: p.PolicyDigest, IntentDigest: p.IntentDigest, InputSnapshotDigest: p.InputSnapshotDigest, ReleaseID: p.ReleaseID, ReleaseChannel: p.Channel, FencingToken: p.FencingToken, ScopeKey: p.ScopeKey}}
	for _, scenario := range []string{"valid", "timeout", "tls mismatch", "cell mismatch", "publication mismatch", "route mismatch", "negative state", "short lease", "stale observation"} {
		t.Run(scenario, func(t *testing.T) {
			m.routeProbe = func(ctx context.Context, host, path, address, state string, timeout time.Duration) (routeprobe.Proof, error) {
				testkit.Check(t, !(host != "api.example.test" || path != "/" || address != c.Address || state != ""), "wrong probe target")
				deadline, ok := ctx.Deadline()
				testkit.Check(t, !(!ok || time.Until(deadline) > time.Duration(g.Policy.ProbeTimeoutMilliseconds)*time.Millisecond), "probe did not retain millisecond deadline")
				proof := base
				binding := *base.TrafficRelease
				proof.TrafficRelease = &binding
				switch scenario {
				case "timeout":
					return routeprobe.Proof{}, routeprobe.ErrUnavailable
				case "tls mismatch":
					return routeprobe.Proof{}, errors.New("TLS verification failed")
				case "cell mismatch":
					proof.GroupID = "foreign"
				case "publication mismatch":
					proof.TrafficRelease.ReleaseID = "foreign"
				case "route mismatch":
					proof.Digest = "sha256:" + strings.Repeat("b", 64)
				case "negative state":
					proof.State = "disabled"
				case "short lease":
					proof.ValidUntil = g.ValidUntil.Add(-time.Second)
				case "stale observation":
					proof.CheckedAt = g.IssuedAt.Add(-time.Second)
				}
				return proof, nil
			}
			measurement := m.probeCandidate(context.Background(), g, c)
			testkit.Require(t, !(measurement.Success != (scenario == "valid") || measurement.Disqualified != (scenario != "valid" && scenario != "timeout")), "local proof classification unsafe", measurement)
		})
	}
}

func TestControlWakeupUsesSignedDeadlinesWithoutExtendingPermission(t *testing.T) {
	m, g, _, _, now := controlFixture(t)
	testkit.NoErr(t, m.Step(context.Background()))
	original := m.Status()
	// A probe which began off the host polling tick must still run at its
	// signed interval, instead of being rounded to the following five seconds.
	m.lastProbe = now.Add(-time.Duration(g.Policy.ProbeIntervalSeconds)*time.Second + 1700*time.Millisecond)
	m.refreshAt = now.Add(time.Minute)
	testkit.Equal(t, m.NextStepDelay(), 1700*time.Millisecond)
	m.refreshAt = now.Add(900 * time.Millisecond)
	testkit.Equal(t, m.NextStepDelay(), 900*time.Millisecond)
	testkit.Require(t, !(m.Status().GrantDigest != original.GrantDigest || m.Status().ValidUntil != original.ValidUntil), "scheduling altered signed authority")
	// After a failed/overdue observation, the helper cannot create an
	// unbounded immediate-retry loop. Revocation checks still run within 5s.
	m.lastProbe, m.refreshAt = now.Add(-time.Hour), now.Add(-time.Second)
	testkit.Equal(t, m.NextStepDelay(), 5*time.Second)
	*now = original.ValidUntil.Add(time.Second)
	if got := m.NextStepDelay(); got != 5*time.Second || m.Status().Primary != "" {
		t.Fatal("expired permission resumed or scheduled an immediate loop", got, m.Status())
	}
}

func TestControlDegradedRefreshMeasuresCadenceFromObservation(t *testing.T) {
	m, g, private, _, now := controlFixture(t)
	g.Candidates = g.Candidates[:1]
	g.MinimumCandidates = 1
	m.fetch = func(context.Context, string) ([]byte, error) { return encodeGrant(t, g, private), nil }
	if err := m.Step(context.Background()); err != nil || !m.Status().Degraded {
		t.Fatal("expected a permitted single-cell observation", err)
	}
	observed := *now
	*now = now.Add(1700 * time.Millisecond)
	m.refreshAt = now.Add(time.Minute)
	m.refreshDegradedSooner(g, m.currentKeys())
	want := observed.Add(time.Duration(g.Policy.ProbeIntervalSeconds) * time.Second)
	testkit.Require(t, m.refreshAt == want, "network time was added to every degraded renewal", m.refreshAt, want)
}

// A negative publication proof revokes local eligibility immediately. Acquiring
// replacement authority must not then wait for the generic five-second retry.
func TestControlNegativeProofCompletesOneBoundedAcquisition(t *testing.T) {
	for _, replacementAvailable := range []bool{true, false} {
		t.Run(fmt.Sprint(replacementAvailable), func(t *testing.T) {
			m, g, private, _, now := controlFixture(t)
			testkit.NoErr(t, m.Step(context.Background()))
			g = activateControl(t, m, g, private, now)
			original := m.Status()
			*now = now.Add(time.Duration(g.Policy.ProbeIntervalSeconds) * time.Second)
			m.refreshAt = now.Add(time.Minute)
			next := cloneGrant(g)
			next.IssuedAt = *now
			for i := range next.Candidates {
				next.Candidates[i].RouteDigests = []string{"sha256:" + strings.Repeat("b", 64)}
				next.Candidates[i].Publication.ReleaseID = "next-release"
				next.Candidates[i].Publication.PublishedAt = next.IssuedAt
				next.Candidates[i].Publication.FencingToken++
			}
			fetches := 0
			m.fetch = func(context.Context, string) ([]byte, error) {
				fetches++
				testkit.Require(t, !(m.Status().Primary != "" || m.pendingRefresh() == nil || m.Status().GrantDigest != original.GrantDigest || m.Status().ValidUntil != original.ValidUntil), "negative proof did not revoke before a joinable refresh", m.Status())
				*now = now.Add(time.Millisecond)
				if !replacementAvailable {
					return nil, errors.New("authority temporarily unavailable")
				}
				return encodeGrant(t, next, private), nil
			}
			m.probe = func(_ context.Context, grant Grant, c Candidate) Measurement {
				fresh := grant.IssuedAt.Equal(next.IssuedAt)
				return Measurement{EdgeID: c.EdgeID, Address: c.Address, Success: fresh, Disqualified: !fresh, Latency: time.Millisecond}
			}
			err := m.Step(context.Background())
			testkit.Require(t, !(fetches != 1 || m.pendingRefresh() != nil), "prompt recovery exceeded one acquisition", fetches)
			if replacementAvailable {
				testkit.Require(t, !(err != nil || m.Status().Primary == "" || m.Status().GrantDigest == original.GrantDigest), "fresh signed and measured publication did not recover promptly", err, m.Status())
			} else {
				testkit.Require(t, !(err == nil || m.Status().Primary != "" || m.Status().ValidUntil != original.ValidUntil), "failed acquisition regained or extended authority", err, m.Status())
				testkit.Equal(t, m.NextStepDelay(), 5*time.Second)
				if err = m.Step(context.Background()); err != nil || fetches != 1 {
					t.Fatal("failed acquisition ignored retry deadline", err, fetches)
				}
			}
		})
	}
}

func TestControlNegativeProofAfterFailedAcquisitionKeepsBackoff(t *testing.T) {
	m, g, private, _, now := controlFixture(t)
	testkit.NoErr(t, m.Step(context.Background()))
	g = activateControl(t, m, g, private, now)
	original := m.Status()
	*now = now.Add(time.Duration(g.Policy.ProbeIntervalSeconds) * time.Second)
	m.refreshAt = time.Time{}
	fetches := 0
	m.fetch = func(context.Context, string) ([]byte, error) {
		fetches++
		return nil, errors.New("authority temporarily unavailable")
	}
	m.probe = func(_ context.Context, _ Grant, c Candidate) Measurement {
		return Measurement{EdgeID: c.EdgeID, Address: c.Address, Disqualified: true}
	}
	if err := m.Step(context.Background()); err == nil || m.Status().Primary != "" {
		t.Fatal("failed authority and negative proof allowed a route", err)
	}
	testkit.Equal(t, m.NextStepDelay(), 5*time.Second)
	*now = now.Add(10 * time.Millisecond)
	_ = m.Step(context.Background())
	testkit.Require(t, !(fetches != 1 || m.Status().ValidUntil != original.ValidUntil || m.Status().Primary != ""), "backoff reacquired or renewed failed permission", fetches, m.Status())
}

type acquisitionRoundTrip func(*http.Request) (*http.Response, error)

func (f acquisitionRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestControlDefersRepeatedAcquisitionAfterAuthorityUnavailable(t *testing.T) {
	for _, kind := range []string{"authority", "transport", "proxy", "incomplete", "oversized", "other-code"} {
		t.Run(kind, func(t *testing.T) {
			m, g, key, _, now := controlFixture(t)
			testkit.NoErr(t, m.Step(context.Background()))
			active := activateControl(t, m, g, key, now)
			original := m.Status()
			calls, alternate := 0, 0
			m.selected.Transport = acquisitionRoundTrip(func(r *http.Request) (*http.Response, error) {
				calls++
				if kind == "transport" {
					return nil, errors.New("connection lost")
				}
				w := httptest.NewRecorder()
				switch kind {
				case "authority":
					w.Header().Set("Cache-Control", "private, no-store")
					httpx.WriteError(w, http.StatusServiceUnavailable, "temporarily busy")
				case "incomplete":
					w.Header().Set("Content-Type", "application/json")
					w.Header().Set("Cache-Control", "private, no-store")
					w.WriteHeader(http.StatusServiceUnavailable)
					w.Write([]byte(`{"retryable":true`))
				case "other-code":
					httpx.WriteJSON(w, http.StatusServiceUnavailable, httpx.ErrorResponse{Code: "upstream_unavailable", Retryable: true})
				case "oversized":
					httpx.WriteError(w, http.StatusServiceUnavailable, strings.Repeat("x", 5000))
				case "proxy":
					http.Error(w, "proxy unavailable", http.StatusServiceUnavailable)
				}
				return w.Result(), nil
			})
			m.acquisition.Transport = acquisitionRoundTrip(func(r *http.Request) (*http.Response, error) {
				alternate++
				return nil, errors.New("alternate unavailable")
			})
			m.fetch = m.fetchGrant
			m.refreshAt = *now
			if err := m.Step(context.Background()); err == nil {
				t.Fatal("failed grant attempt reported success")
			}
			if calls != 1 {
				t.Fatalf("expected one selected request, got %d", calls)
			}
			if kind == "authority" && alternate != 0 {
				t.Fatalf("repeated a completed authority decision on %d alternate paths", alternate)
			}
			if kind != "authority" && alternate != 1 {
				t.Fatalf("missing bounded recovery after %s failure, attempts=%d", kind, alternate)
			}
			if m.Status().ValidUntil != active.ValidUntil || m.Status().GrantDigest != original.GrantDigest {
				t.Fatal("failed request changed the signed lease")
			}
			if delay := m.NextStepDelay(); delay != 5*time.Second {
				t.Fatalf("unexpected retry delay %s", delay)
			}
			*now = now.Add(time.Second)
			_ = m.Step(context.Background())
			if calls != 1 {
				t.Fatal("reissued acquisition during backoff")
			}
			*now = now.Add(4 * time.Second)
			_ = m.Step(context.Background())
			if calls != 2 {
				t.Fatalf("expected one new attempt at retry deadline, total %d", calls)
			}
			*now = active.ValidUntil
			if m.Status().Primary != "" {
				t.Fatal("failed renewal kept an expired primary")
			}
		})
	}
}
