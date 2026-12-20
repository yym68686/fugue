package edge

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fugue/internal/bundleauth"
	"fugue/internal/config"
	"fugue/internal/edgetopology"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformconsumer"
	"fugue/internal/platformcontrol"
	"fugue/internal/platformsafety"
	"fugue/internal/routeartifact"
	"fugue/internal/routeprobe"
	"fugue/internal/routeproof"
	"fugue/internal/testkit"
	"fugue/internal/trafficbinding"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestTrafficServingReportsOnlyDurablyAppliedAndProbedRelease(t *testing.T) {
	for _, mode := range []string{"valid", "host-enroll", "host-mixed", "valid-host", "valid-host-full", "host-wrong-owner", "host-stale-member", "valid-group-generation", "valid-static-policy", "valid-bundle-renewal", "valid-bundle-reread", "valid-bundle-retry", "persistent-binding-mismatch", "tls-parent-race", "tls-parent-invalid", "valid-cell", "valid-cell-routes", "route-proof-mismatch", "tls-failed", "cache-missing", "cache-different", "caddy-not-applied", "assignment-changed", "tls-assignment-changed", "tls-identity-denied", "bundle-changed", "shadow", "newer-full", "unverified-parent", "unverified-tls", "missing-tls-assignment", "cursor-corrupt", "cursor-unwritable", "recover-after-failure", "restart-after-failure", "report-rejected", "positive-report-rejected", "activation-lost", "inactive"} {
		t.Run(mode, func(t *testing.T) {
			now := time.Now().UTC()
			group := "edge-group-test"
			if strings.HasPrefix(mode, "valid-cell") {
				group = "cell-a"
			}
			host := "app.example.test"
			scope := "global"
			request := platformconfig.CompileRequest{Intent: platformconfig.PlatformIntent{Generation: "intent", Scope: "global", Routes: []platformconfig.RouteIntent{{Hostname: host, UpstreamURL: "http://origin:8080", Enabled: true, TLSPolicy: model.EdgeRouteTLSPolicyPlatform}}, TLS: []platformconfig.TLSIntent{{Hostname: host, Policy: model.EdgeRouteTLSPolicyPlatform}}}, Policy: platformconfig.PolicySnapshot{Generation: "policy", Scope: "global", TrafficRolloutCohorts: []platformconfig.TrafficRolloutCohort{{ID: "first", EdgeGroupIDs: []string{group}}}, TLSReadiness: &platformconfig.ReadinessProbePolicy{ProbeIntervalSeconds: 10, ProbeTimeoutSeconds: 1, FactFreshnessSeconds: 60, MaxConcurrency: 2, MaxProbes: 10}}}
			if mode == "valid-static-policy" {
				request.Intent.Routes[0].AppID, request.Intent.Routes[0].TenantID = "app-a", "tenant-a"
				availability := model.DNSAvailabilityPolicy{Version: model.DNSAvailabilityVersion, OrderedEdgeIDs: []string{"static-a", "edge-a"}, RecoverySuccesses: 3, RecoveryMinSeconds: 60}
				request.Policy.DNSPlacementMode = platformconfig.DNSPlacementConsumerReadiness
				request.Policy.DNSReadiness = request.Policy.TLSReadiness
				request.Policy.MinimumHealthyEdges = 1
				request.Intent.DNSConsumers = []platformconfig.DNSConsumerIntent{{NodeID: "dns-a", EdgeGroupID: group, Zones: []string{"example.test"}, ProbeLabel: "probe", ProbeTTL: 60}}
				request.RuntimeSnapshot = platformconfig.RuntimeSnapshot{CapturedAt: &now, DNSConsumers: []platformconfig.DNSConsumerObservation{{NodeID: "dns-a", EdgeGroupID: group, ObservedAt: now, A: []string{"8.8.8.8"}}}}
				request.Policy.DNSClientPolicies = []platformconfig.DNSClientPolicy{{NodeID: "dns-a"}}
				request.Policy.DNSAuthorities = []platformconfig.DNSAuthorityPolicy{{NodeID: "dns-a", Zone: "example.test", Nameservers: []string{"ns.example.test"}, TTLSeconds: 60, RefreshSeconds: 300, RetrySeconds: 60, ExpireSeconds: 3600}}
				request.Policy.DNSQueryPolicy = &platformconfig.DNSQueryPolicy{RankingMode: "active", PreferenceMode: "runtime_locality", MinimumTTLSeconds: 60, MaximumTTLSeconds: 120, AvailabilityRoutes: []platformconfig.DNSAvailabilityRoute{{Hostname: host, Policy: availability}}}
				request.Policy.StaticEdgeRoutes = []platformconfig.StaticEdgeDNSRoute{{AppID: "app-a", TenantID: "tenant-a", Hostname: host, Routing: model.AppStaticEdgeRouting{Version: model.StaticEdgeDNSVersion, Availability: availability, Candidates: []model.StaticEdgeDNSCandidate{{RegistrationID: "registration-a", EdgeID: "static-a", Addresses: []string{"1.1.1.1"}, ProbePath: "/health", RouteDigest: "sha256:" + strings.Repeat("c", 64), StatusCode: 200}}}}}
			}
			if mode == "valid-cell-routes" {
				scope = platformconfig.AuthorityCellScope(group)
				request.Intent.Scope, request.Policy.Scope = scope, scope
				request.Intent.AuthorityCellID, request.Policy.AuthorityCellID = group, group
				request.Intent.PublicationRole, request.Policy.PublicationRole = platformconfig.PublicationRoleCellRoutes, platformconfig.PublicationRoleCellRoutes
				request.Intent.EdgeTopology = &edgetopology.Intent{SchemaVersion: edgetopology.SchemaVersion, Cells: []edgetopology.AuthorityCell{{ID: group}}, Pools: []edgetopology.ServingPool{{ID: "pool-public"}}, Edges: []edgetopology.Edge{{ID: "edge", AuthorityCellID: group, ServingPoolIDs: []string{"pool-public"}, Capabilities: []string{"http", "tls"}, FailureDomains: map[string]string{"host": "edge"}}}}
				topology := testkit.Must(platformconfig.TrafficConsumerTopologyFromIntent(request.Intent))(t)
				request.Policy.ConsumerTopologyDigest, _ = platformconfig.Digest(topology)
			}
			compiled, err := platformconfig.Compile(request)
			mustNoErr(t, err)
			keys := bundleauth.NewKeyring("synthetic-serving-key", "key", "", "", nil)
			sign := func(a model.PlatformArtifact, id string) model.PlatformArtifact {
				a.ID, a.ScopeKey, a.Status, a.GenerationSequence = id, scope, model.PlatformArtifactStatusValidated, 1
				a.ContentHash, _ = platformconfig.Digest(a.Content)
				a = testkit.Must(platformsafety.SignPlatformArtifact(a, keys))(t)
				return a
			}
			route := sign(compiled.RouteArtifact, "route")
			tlsArtifact := sign(compiled.TLSArtifact, "tls")
			if mode == "tls-parent-race" || mode == "tls-parent-invalid" {
				tlsArtifact = sign(compiled.TLSArtifact, "tls-other")
			}
			ids := []string{"route", "dns", "tls"}
			if mode == "valid-cell-routes" {
				ids = []string{"route", "tls"}
			}
			parent := sign(platformconfig.BuildReleaseSetArtifact(compiled.ReleaseSet, ids, now), "parent")
			release := model.PlatformArtifactRelease{ID: "release", ArtifactID: parent.ID, ArtifactKind: parent.ArtifactKind, ScopeKey: scope, Generation: parent.Generation, ReleaseChannel: "gray", CanaryRuleRef: "cohort=first", FencingToken: 2, Status: model.PlatformArtifactReleaseStatusActive}
			if mode == "valid-host-full" {
				release.ReleaseChannel, release.CanaryRuleRef = "full", ""
			}
			assignment := func(a model.PlatformArtifact) model.PlatformConsumerAssignment {
				return model.PlatformConsumerAssignment{ExpectedConsumerSetID: "set-" + a.ID, ReleaseSetID: parent.ID, ArtifactReleaseID: release.ID, ArtifactID: a.ID, ArtifactKind: a.ArtifactKind, ScopeKey: scope, Revision: 1, ExpectedGeneration: a.Generation, ContentHash: a.ContentHash, GenerationSequence: 1, FencingToken: 2, ReleaseChannel: release.ReleaseChannel}
			}
			ra, ta := assignment(route), assignment(tlsArtifact)
			projection, err := routeartifact.ProjectRelease(parent, route, ra, release, keys)
			mustNoErr(t, err)
			bundle, err := routeartifact.MaterializeSnapshotForGroup(projection, group)
			mustNoErr(t, err)
			bundle.Version = "group-publication"
			if mode == "valid-group-generation" {
				bundle.Generation = "independent-group-generation"
			}
			bundle.GeneratedAt = now
			bundle = bundleauth.SignEdgeRouteBundleWithKeyring(bundle, keys, time.Hour)
			shadow := mode == "host-enroll" || mode == "host-mixed"
			trial := release
			trial.ID, trial.ReleaseChannel, trial.FencingToken, trial.CanaryRuleRef = "new-shadow", "shadow", 9, ""
			trialRoute, trialTLS := ra, ta
			for _, a := range []*model.PlatformConsumerAssignment{&trialRoute, &trialTLS} {
				a.ArtifactReleaseID, a.ReleaseChannel, a.FencingToken = trial.ID, trial.ReleaseChannel, trial.FencingToken
			}
			var trialProjection model.EdgeRouteIntentSnapshot
			if shadow {
				trialProjection, err = routeartifact.ProjectRelease(parent, route, trialRoute, trial, keys)
				mustNoErr(t, err)
			}
			var staged []platformcontrol.PlatformConsumerHeartbeatEnvelope
			var reports []platformcontrol.PlatformConsumerHeartbeatEnvelope
			changed := false
			rejectReport := false
			routeCalls := 0
			tlsCalls := 0
			var installCurrent func()
			identityReads := 0
			assignmentReads := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/edge/nodes/edge/host-serving":
					var observed platformconsumer.HostObservationRequest
					if json.NewDecoder(r.Body).Decode(&observed) != nil || !observed.AcceptShadow || r.Header.Get("Authorization") != "Bearer edge-scoped" || r.URL.RawQuery != "" || r.Method != "POST" {
						t.Error("invalid standalone identity request")
						w.WriteHeader(403)
						return
					}
					recv := observed.Receiver
					if mode == "host-wrong-owner" {
						recv.Invocation = "different"
					}
					member := routeartifact.Member{Artifact: route, Assignment: ra, Release: release}
					if mode == "host-stale-member" {
						member.Assignment.FencingToken++
					}
					h := platformconsumer.HostObservation{Identity: platformconsumer.Identity{Token: "host-reporter", ExpiresAt: time.Now().Add(110 * time.Second), Component: "edge-worker", NodeID: "edge", ScopeKey: scope, ArtifactKinds: []string{route.ArtifactKind, tlsArtifact.ArtifactKind}},
						Receiver: recv, Binding: projection.TrafficRelease, Parent: parent, Route: member, TLS: routeartifact.Member{Artifact: tlsArtifact, Assignment: ta, Release: release}}
					if shadow {
						h.Identity.Token = "shadow-ticket"
						h.Route.Assignment, h.TLS.Assignment = trialRoute, trialTLS
						h.Route.Release, h.TLS.Release = trial, trial
						h.Binding = trialProjection.TrafficRelease
						if mode == "host-mixed" {
							h.TLS.Assignment.ReleaseChannel = "gray"
						}
					}
					json.NewEncoder(w).Encode(h)
				case "/v1/platform-state/consumers/shadow-heartbeat":
					if r.Header.Get("Authorization") != "Bearer shadow-ticket" || !shadow {
						t.Error("shadow report sent without candidate authority")
					}
					var fact platformcontrol.PlatformConsumerHeartbeatEnvelope
					mustNoErr(t, json.NewDecoder(r.Body).Decode(&fact))
					staged = append(staged, fact)
					json.NewEncoder(w).Encode(model.PlatformConsumerHeartbeatResponse{Consumer: model.PlatformConsumerInstance{IdentityVerified: true, ConsumerID: fact.ConsumerID, Sequence: fact.Sequence, ExpectedConsumerSetID: fact.ExpectedConsumerSetID, EvidenceHash: fact.EvidenceHash}})
				case "/v1/platform-state/consumers/identity":
					identityReads++
					if mode == "tls-identity-denied" && identityReads == 2 {
						w.WriteHeader(http.StatusForbidden)
						return
					}
					if (mode == "valid-bundle-reread" && identityReads == 1) || (mode == "valid-bundle-retry" && identityReads == 2) {
						installCurrent()
					}
					identity := map[string]any{"token": "token", "component": "edge-worker", "node_id": "edge", "scope_key": scope, "artifact_kinds": []string{route.ArtifactKind, tlsArtifact.ArtifactKind}, "expires_at": time.Now().Add(time.Minute)}
					if strings.HasPrefix(mode, "valid-cell") {
						identity["authority_id"], identity["consumer_id"] = "cell-a", "edge-worker:cell-a:edge"
					}
					json.NewEncoder(w).Encode(identity)
				case "/v1/platform-state/consumers/assignment":
					assignmentReads++
					testkit.Check(t, r.URL.Query().Get("serving_only") == "true", "serving observation used an unselected release lane")
					items := []model.PlatformConsumerAssignment{ra, ta}
					if mode == "missing-tls-assignment" {
						items = items[:1]
					}
					if changed {
						if mode == "tls-assignment-changed" {
							items[1].FencingToken++
						} else {
							items[0].FencingToken++
						}
						if mode == "newer-full" {
							items[0].ReleaseChannel, items[1].ReleaseChannel = "full", "full"
						}
					}
					json.NewEncoder(w).Encode(model.PlatformConsumerAssignmentResponse{Assignments: items})
				case "/v1/platform-state/consumers/artifacts/route":
					json.NewEncoder(w).Encode(map[string]any{"artifact": route, "assignment": ra, "release": release})
				case "/v1/platform-state/consumers/artifacts/tls", "/v1/platform-state/consumers/artifacts/tls-other":
					if mode == "tls-parent-race" {
						ra.Revision++
					}
					json.NewEncoder(w).Encode(map[string]any{"artifact": tlsArtifact, "assignment": ta, "release": release})
				case "/v1/platform-state/consumers/artifacts/parent":
					json.NewEncoder(w).Encode(map[string]any{"artifact": parent, "assignment": ra, "release": release})
				case "/v1/platform-state/consumers/trusted-heartbeat":
					var h platformcontrol.PlatformConsumerHeartbeatEnvelope
					mustNoErr(t, json.NewDecoder(r.Body).Decode(&h))
					if !slices.Contains(h.CompatibilityCapabilities, platformcontrol.TrafficReleaseCapabilityV1) || !slices.Contains(h.CompatibilityCapabilities, platformcontrol.CellRoutesCapabilityV1) || !slices.Contains(h.CompatibilityCapabilities, platformcontrol.StaticEdgePolicyCapabilityV1) {
						t.Error("executor capability missing")
					}
					reports = append(reports, h)
					if mode == "positive-report-rejected" {
						if h.ApplyStatus == "applied" {
							w.WriteHeader(http.StatusBadGateway)
						} else {
							w.WriteHeader(http.StatusServiceUnavailable)
						}
						return
					}
					if rejectReport && h.ArtifactKind == route.ArtifactKind {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					json.NewEncoder(w).Encode(model.PlatformConsumerHeartbeatResponse{Consumer: model.PlatformConsumerInstance{IdentityVerified: true, ConsumerID: h.ConsumerID, Sequence: h.Sequence, EvidenceHash: h.EvidenceHash, ExpectedConsumerSetID: h.ExpectedConsumerSetID}})
				default:
					t.Error("unexpected request", r.URL.Path)
					w.WriteHeader(404)
				}
			}))
			defer server.Close()
			dir := t.TempDir()
			cache := filepath.Join(dir, "routes.json")
			token := filepath.Join(dir, "token")
			os.WriteFile(token, []byte("pod-token"), 0600)
			s := NewService(config.EdgeConfig{APIURL: server.URL, PlatformScopeKey: scope, EdgeID: "edge", EdgeGroupID: group, CachePath: cache, CaddyEnabled: true, CaddyListenAddr: "127.0.0.1:8443", CaddyTLSMode: "internal", BundleSigningKey: "synthetic-serving-key", BundleSigningKeyID: "key"}, nil)
			s.PlatformTokenFile = token
			if mode == "activation-lost" || mode == "inactive" {
				activeSlot := model.EdgeSlotA
				if mode == "inactive" {
					activeSlot = model.EdgeSlotB
				}
				s.Config.EdgeSlot = model.EdgeSlotA
				s.RouteBundleSource = RouteBundleSourceConfig{URL: server.URL + edgeControlBundlePath, CandidateURL: server.URL + edgeControlCandidateBundlePath, TokenFile: token, VerifierKeyringFile: filepath.Join(dir, "verifier"), ActivationStateFile: writeInventoryActivationFixture(t, now, group, activeSlot, strings.Repeat("1", 40))}
			}
			s.recordSyncSuccess(bundle, "", now, false)
			s.recordCaddyApply(bundle.Version, len(bundle.Routes), "config", nil)
			raw, _ := json.Marshal(cacheFile{Version: cacheFileVersion, Bundle: bundle})
			os.WriteFile(cache, raw, 0600)
			installCurrent = func() {
				s.recordSyncSuccess(bundle, "", now, false)
				s.recordCaddyApply(bundle.Version, len(bundle.Routes), "config", nil)
			}
			if mode == "valid-bundle-reread" || mode == "valid-bundle-retry" || mode == "persistent-binding-mismatch" {
				old := bundle
				old.TrafficRelease = trafficbinding.Clone(bundle.TrafficRelease)
				old.TrafficRelease.ReleaseID = "previous-release"
				s.recordSyncSuccess(old, "", now, false)
				s.Config.SyncInterval = time.Millisecond
			}
			switch mode {
			case "host-enroll", "host-mixed", "valid-host", "valid-host-full", "host-wrong-owner", "host-stale-member":
				s.Config.CaddyProxyProtocolEnabled = true
				s.Config = standaloneHostConfig(s.Config)
				s.Config.BundleSigningKey = ""
				s.Config.EdgeToken = "edge-scoped"
				s.Config.EdgeInstanceUID = "host-" + strings.Repeat("a", 32)
				s.Config.EdgeReleaseEpoch = strings.Repeat("b", 40)
				s.PlatformTokenFile = ""
				s.hostDiscovery = &hostDiscovery{invocation: strings.Repeat("c", 32)}
				s.recordCaddyApply("", 0, "", nil)
			case "cache-missing":
				os.Remove(cache)
			case "cache-different":
				os.WriteFile(cache, []byte("{}"), 0600)
			case "caddy-not-applied":
				s.recordCaddyApply("old", 1, "config", nil)
			case "unverified-parent":
				parent.ContentHash = "sha256:tampered"
			case "unverified-tls":
				tlsArtifact.ContentHash = "sha256:tampered"
			case "cursor-corrupt":
				os.WriteFile(cache+".platform-serving-cursor.json", []byte("invalid"), 0600)
			case "cursor-unwritable":
				os.Mkdir(cache+".platform-serving-cursor.json", 0700)
			case "shadow":
				s.bundle.TrafficRelease.ReleaseChannel = "shadow"
			}
			probe := func(_ context.Context, r model.EdgeRouteBinding, _ time.Duration) (routeprobe.Proof, error) {
				routeCalls++
				d, _ := routeproof.Digest(r)
				p := routeprobe.Proof{Digest: d, Version: bundle.Version, EdgeID: "edge", GroupID: group, CheckedAt: time.Now().UTC(), ValidUntil: time.Now().Add(time.Minute)}
				if mode == "activation-lost" {
					os.Remove(s.RouteBundleSource.ActivationStateFile)
				}
				if mode == "route-proof-mismatch" {
					p.Version = "old"
				}
				if mode == "assignment-changed" || mode == "tls-assignment-changed" || mode == "newer-full" {
					changed = true
				}
				return p, nil
			}
			tlsProbe := func(context.Context, string, string, bool, time.Duration) (*platformTLSCertificate, error) {
				tlsCalls++
				if mode == "tls-failed" {
					return nil, errors.New("handshake failed")
				}
				if mode == "bundle-changed" {
					s.bundle.Version = "changed"
				}
				if mode == "valid-bundle-renewal" && tlsCalls == 1 {
					bundle.Version += "-renewed"
					installCurrent()
					raw, _ := json.Marshal(cacheFile{Version: cacheFileVersion, Bundle: bundle})
					mustNoErr(t, os.WriteFile(cache, raw, 0600))
				}
				leaf := &x509.Certificate{Raw: []byte("certificate"), DNSNames: []string{host}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour)}
				return &platformTLSCertificate{Leaf: leaf, ValidUntil: leaf.NotAfter}, nil
			}
			// Run the real local transport through the complete shadow, gray
			// and full reporting paths. Only the trusted test root is injected.
			if s.hostDiscovery != nil {
				crt, key := testCaddyTLSKeyPair(t, host)
				roots := x509.NewCertPool()
				roots.AppendCertsFromPEM([]byte(crt))
				listener := httptest.NewUnstartedServer(http.HandlerFunc(s.handleRouteProof))
				listener.TLS = &tls.Config{Certificates: []tls.Certificate{testkit.Must(tls.X509KeyPair([]byte(crt), []byte(key)))(t)}}
				listener.StartTLS()
				defer listener.Close()
				s.hostDiscovery.address = netip.MustParseAddrPort(listener.Listener.Addr().String())
				mustNoErr(t, s.hostDiscovery.setLeaves(map[string][]byte{host: []byte(crt + "\n" + key)}))
				probe = func(ctx context.Context, r model.EdgeRouteBinding, timeout time.Duration) (routeprobe.Proof, error) {
					routeCalls++
					return s.probePlatformServingRouteWithRoots(ctx, r, timeout, roots)
				}
				tlsProbe = func(ctx context.Context, addr, name string, proxy bool, timeout time.Duration) (*platformTLSCertificate, error) {
					tlsCalls++
					return s.probeServingTLSWithRoots(ctx, addr, name, proxy, timeout, roots)
				}
			}
			err = s.syncPlatformServing(context.Background(), probe, tlsProbe)
			if shadow {
				if len(reports) != 0 || assignmentReads != 0 || s.platformServingEvidence != nil || routeCalls != 0 {
					t.Fatal("shadow changed serving evidence")
				}
				if _, e := os.Stat(cache + ".platform-serving.json"); !os.IsNotExist(e) {
					t.Fatal("shadow persisted serving receipt")
				}
				if current, ok := s.Bundle(); !ok || current.TrafficRelease.ReleaseID != release.ID {
					t.Fatal("shadow replaced active configuration")
				}
				if mode == "host-mixed" {
					if err == nil || len(staged) != 0 {
						t.Fatal("mixed release accepted", err)
					}
					return
				}
				mustNoErr(t, err)
				if len(staged) != 2 || staged[0].ArtifactKind != route.ArtifactKind || staged[1].ArtifactKind != tlsArtifact.ArtifactKind || tlsCalls != 1 {
					t.Fatal("missing isolated shadow observations", len(staged), tlsCalls)
				}
				for _, v := range staged {
					if v.FencingToken != 9 || v.CandidateGeneration != v.DesiredGeneration || v.ApplyStatus != "staged" || v.ProbeStatus != "shadow_validated" || v.ActualGeneration != "" || v.LKGGeneration != "" || v.ServingLKG {
						t.Fatal("incorrect shadow report", v)
					}
				}
				if !slices.Contains(staged[0].CompatibilityCapabilities, platformcontrol.OriginServiceBindingCapabilityV1) {
					t.Fatal("missing signed Service support")
				}
				shadow = false
				mustNoErr(t, s.syncPlatformServing(context.Background(), probe, tlsProbe))
				if len(staged) != 2 || len(reports) != 2 || tlsCalls != 2 || routeCalls != 1 {
					t.Fatal("serving selection reused candidate evidence")
				}
				for _, v := range reports {
					if v.FencingToken != release.FencingToken || v.ActualGeneration == "" || v.ApplyStatus != "applied" || v.ProbeStatus != "passed" {
						t.Fatal("lost real serving report after promotion")
					}
				}
				return
			}
			if mode == "positive-report-rejected" {
				s.servingObservations.mu.Lock()
				observed := cloneServingObservation(s.servingObservations.latest)
				s.servingObservations.mu.Unlock()
				testkit.Require(t, !(err == nil || len(reports) != 3 || observed.Stage != "positive_route_report" || observed.Request == nil || observed.Request.HTTPStatus != 502 || observed.Negative.Request == nil || observed.Negative.Request.HTTPStatus != 503 || observed.Negative.Attempted != 2 || observed.Negative.Accepted != 0 || s.platformServingEvidence != nil), "original and negative request failures were conflated", err, reports, observed)
				return
			}
			if mode == "tls-failed" || mode == "route-proof-mismatch" || mode == "cache-missing" || mode == "caddy-not-applied" {
				s.servingObservations.mu.Lock()
				observed := cloneServingObservation(s.servingObservations.latest)
				s.servingObservations.mu.Unlock()
				testkit.Require(t, !(observed.Outcome != "failed" || observed.Negative.Attempted != 2 || observed.Negative.Accepted != 2 || observed.Negative.Sequence != reports[0].Sequence || observed.Applied != observed.Expected), "lost negative heartbeat cause or publication", observed)
				switch mode {
				case "tls-failed":
					testkit.Require(t, !(observed.Stage != "tls_readiness" || observed.Cause != "tls_incomplete" || observed.TLS.Failed != 1 || observed.TLS.Failures[0].Reason != "tls_handshake_failed"), observed)
				case "route-proof-mismatch":
					testkit.Require(t, !(observed.Stage != "route_probes" || observed.Routes.Failed != 1 || observed.Routes.Failures[0].Reason != "route_proof_mismatch"), observed)
				default:
					testkit.Require(t, !(observed.Stage != "executor_validation" || observed.Cause == ""), observed)
				}
			}
			if mode == "valid-bundle-renewal" {
				testkit.Require(t, !(err != nil || len(reports) != 2 || routeCalls != 2 || tlsCalls != 2), "renewal failed to re-observe without negative or stale reports", err, reports, routeCalls, tlsCalls)
				for _, h := range reports {
					testkit.Require(t, !(h.ApplyStatus != "applied" || h.ProbeStatus != "passed"), "renewal reported a false failure", h)
				}
				var receipt platformServingReceipt
				raw, err := os.ReadFile(cache + ".platform-serving.json")
				testkit.Require(t, !(err != nil || json.Unmarshal(raw, &receipt) != nil || receipt.BundleVersion != bundle.Version), "stale renewed bundle receipt", err)
				return
			}
			if mode == "tls-parent-race" || mode == "tls-parent-invalid" {
				wantReads := 2
				if mode == "tls-parent-race" {
					wantReads = 6
				}
				testkit.Require(t, !(err == nil || errors.Is(err, platformconsumer.ErrAssignmentChanged) != (mode == "tls-parent-race") || identityReads != wantReads || len(reports) != 0 || routeCalls != 0 || tlsCalls != 0), "sibling mismatch was accepted or retried without assignment change", err, identityReads, reports)
				return
			}
			if mode == "persistent-binding-mismatch" {
				testkit.Require(t, !(!errors.Is(err, errServingTrafficReleaseMismatch) || identityReads != 3 || len(reports) != 0 || routeCalls != 0 || tlsCalls != 0), "mismatch was acknowledged or retry was unbounded", err, identityReads, reports)
				if _, e := os.Stat(cache + ".platform-serving.json"); !os.IsNotExist(e) {
					t.Fatal("unmatched release persisted a positive receipt", e)
				}
				return
			}
			if mode == "inactive" {
				testkit.Require(t, !(err != nil || len(reports) != 0 || routeCalls != 0 || tlsCalls != 0), "inactive worker reported serving", err, reports)
				return
			}
			if mode == "recover-after-failure" || mode == "restart-after-failure" || mode == "report-rejected" {
				testkit.Require(t, !(err != nil || len(reports) != 2), "initial positive observation failed", err, reports)
				positive, err := os.ReadFile(cache + ".platform-serving.json")
				mustNoErr(t, err)
				// A persisted cursor ahead of the wall clock must remain monotonic.
				future := time.Now().Add(time.Hour).UnixNano()
				raw, _ := json.Marshal(future)
				mustNoErr(t, os.WriteFile(cache+".platform-serving-cursor.json", raw, 0600))
				s.recordCaddyApply("old", 1, "config", nil)
				rejectReport = mode == "report-rejected"
				if err := s.syncPlatformServingOnce(context.Background(), probe, tlsProbe); err == nil || len(reports) != 4 || s.platformServingEvidence != nil {
					t.Fatal("failure retained positive convergence", err, reports)
				}
				if mode == "report-rejected" {
					s.servingObservations.mu.Lock()
					observed := cloneServingObservation(s.servingObservations.latest)
					s.servingObservations.mu.Unlock()
					testkit.Require(t, !(observed.Stage != "executor_validation" || observed.Cause != "executor_not_current" || observed.Request != nil || observed.Negative.Request == nil || observed.Negative.Request.HTTPStatus != 503 || observed.Negative.Request.Operation != "trusted_heartbeat" || observed.Negative.Request.Phase != "status"), "negative reporting failure was confused with original verification failure", observed)
					cloned := cloneServingObservation(observed)
					cloned.Negative.Request.HTTPStatus = 401
					testkit.Require(t, observed.Negative.Request.HTTPStatus == 503, "request receipt aliases snapshot")
				}
				for _, h := range reports[2:] {
					assertTrafficServingFailure(t, h)
					testkit.Require(t, h.Sequence > future, "failure cursor moved backwards")
				}
				unchanged, err := os.ReadFile(cache + ".platform-serving.json")
				testkit.Require(t, !(err != nil || string(unchanged) != string(positive)), "failure replaced positive receipt", err)
				current, _ := s.Bundle()
				testkit.Require(t, reflect.DeepEqual(current, bundle), "failure changed serving bundle")
				if mode == "restart-after-failure" {
					s = NewService(s.Config, nil)
					s.PlatformTokenFile = token
					s.recordSyncSuccess(bundle, "", now, false)
				}
				rejectReport = false
				s.recordCaddyApply(bundle.Version, len(bundle.Routes), "config", nil)
				if err := s.syncPlatformServingOnce(context.Background(), probe, tlsProbe); err != nil || len(reports) != 6 || routeCalls != 2 || tlsCalls != 2 {
					t.Fatal("recovery failed to reprobe", err, reports, routeCalls, tlsCalls)
				}
				for _, h := range reports[4:] {
					testkit.Require(t, !(h.Sequence <= reports[2].Sequence || h.ApplyStatus != "applied" || h.ProbeStatus != "passed"), "recovery cursor or evidence invalid", h)
				}
				return
			}
			if !strings.HasPrefix(mode, "valid") {
				testkit.Require(t, !(mode == "missing-tls-assignment" && errors.Is(err, platformconsumer.ErrNoServingAssignment)), "missing TLS assignment authorized shadow fallback for a selected route")
				wantReports := 0
				switch mode {
				case "route-proof-mismatch", "tls-failed", "cache-missing", "cache-different", "caddy-not-applied", "bundle-changed":
					wantReports = 2
				}
				testkit.Require(t, !(err == nil || len(reports) != wantReports), "incorrect failed serving report", mode, err, reports)
				for _, h := range reports {
					assertTrafficServingFailure(t, h)
				}
				if _, err := os.Stat(cache + ".platform-serving.json"); !os.IsNotExist(err) {
					t.Fatal("failure persisted positive receipt", err)
				}
				return
			}
			testkit.Require(t, !(err != nil || len(reports) != 2 || routeCalls != 1 || tlsCalls != 1), "valid serving failed", err, reports, routeCalls, tlsCalls)
			testkit.Requiref(t, !(mode == "valid" && (assignmentReads != 4 || identityReads != 2)), "wanted two observation GETs plus one per heartbeat, and two live credential exchanges; got %d GETs, %d exchanges", assignmentReads, identityReads)
			for _, h := range reports {
				testkit.Require(t, !(strings.HasPrefix(mode, "valid-cell") && (h.ConsumerID != "edge-worker:cell-a:edge" || h.NodeID != "edge")), "neutral serving fact lost its authority", h)
				testkit.Require(t, !(h.ApplyStatus != "applied" || h.ProbeStatus != "passed" || h.ActualGeneration != h.DesiredGeneration || h.LKGGeneration != h.DesiredGeneration || (mode == "valid-group-generation" && h.LKGGeneration == bundle.Generation) || h.ServingLKG), "incorrect serving or LKG claim", h)
			}
			var receipt platformServingReceipt
			data, e := os.ReadFile(cache + ".platform-serving.json")
			testkit.Require(t, !(e != nil || json.Unmarshal(data, &receipt) != nil || receipt.Sequence != reports[0].Sequence || receipt.Route.ReleaseSet.ID != parent.ID), "missing durable evidence")
			before := receipt.Sequence
			testkit.NoErr(t, s.syncPlatformServingOnce(context.Background(), probe, tlsProbe))
			testkit.Require(t, !(routeCalls != 1 || tlsCalls != 1 || reports[2].Sequence <= before), "signed probe interval ignored")
			s.platformServingEvidence = nil // restart loses the volatile proof cache
			testkit.NoErr(t, s.syncPlatformServingOnce(context.Background(), probe, tlsProbe))
			testkit.Require(t, !(routeCalls != 2 || tlsCalls != 2), "restart reused persisted evidence")
		})
	}
}

func assertTrafficServingFailure(t *testing.T, h platformcontrol.PlatformConsumerHeartbeatEnvelope) {
	t.Helper()
	testkit.Require(t, !(h.ApplyStatus != "failed" || h.ProbeStatus != "failed" || h.ActualGeneration != "" || h.LKGGeneration != "" || h.ServingLKG || h.LastError == "" || h.ExpectedConsumerSetID == "" || h.Sequence <= 0 || h.Nonce == ""), "failure claimed unverified serving evidence", h)
	mustNoErr(t, platformcontrol.ValidatePlatformConsumerHeartbeat(h, nil, time.Now().UTC(), platformcontrol.PlatformConsumerHeartbeatValidationPolicy{}))
	digest, err := platformcontrol.ComputePlatformConsumerHeartbeatEvidenceHash(h)
	testkit.Require(t, !(err != nil || digest != h.EvidenceHash), "failure evidence mismatch", err)
}

func TestTrafficServingRouteProbeUsesTLSAndNonce(t *testing.T) {
	now := time.Now()
	cert, key := testCaddyTLSKeyPairAt(t, "app.example.test", now.Add(-time.Hour), now.Add(time.Hour))
	pair, err := tls.X509KeyPair([]byte(cert), []byte(key))
	mustNoErr(t, err)
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM([]byte(cert))
	route := model.EdgeRouteBinding{Hostname: "app.example.test", PathPrefix: "/", EdgeGroupID: "edge-group-test", RoutePolicy: model.EdgeRoutePolicyEnabled, Status: model.EdgeRouteStatusActive, UpstreamURL: "http://never-contacted"}
	s := NewService(config.EdgeConfig{EdgeID: "edge", EdgeGroupID: "edge-group-test"}, nil)
	s.recordSyncSuccess(model.EdgeRouteBundle{Version: "serving", ValidUntil: now.Add(time.Minute), Routes: []model.EdgeRouteBinding{route}}, "", now, false)
	server := httptest.NewUnstartedServer(s.ProxyHandler())
	server.TLS = &tls.Config{Certificates: []tls.Certificate{pair}}
	server.StartTLS()
	defer server.Close()
	u, _ := url.Parse(server.URL)
	s.Config.CaddyListenAddr = u.Host
	proof, err := s.probePlatformServingRouteWithRoots(context.Background(), route, time.Second, roots)
	testkit.Require(t, !(err != nil || proof.Version != "serving" || proof.EdgeID != "edge"), "real TLS route proof failed", proof, err)
	// Bind the same real HTTPS path to a traffic release. The parser must
	// preserve immutable provenance and refuse malformed/shadow bindings.
	d := "sha256:" + strings.Repeat("a", 64)
	binding := &model.TrafficReleaseBinding{Schema: trafficbinding.Schema, ReleaseSetID: "parent", ReleaseSetDigest: d, ReleaseSetGeneration: "parent-gen", RouteArtifactID: "route", RouteArtifactDigest: d, RouteArtifactGeneration: "route-gen", RouteArtifactSequence: 1, ReleaseID: "release", ReleaseChannel: "full", FencingToken: 1, ScopeKey: "global", IntentDigest: d, PolicyDigest: d, InputSnapshotDigest: d, CompilerVersion: "compiler", ProjectionDigest: d}
	s.recordSyncSuccess(model.EdgeRouteBundle{Version: "bound", ValidUntil: now.Add(time.Minute), TrafficRelease: binding, Routes: []model.EdgeRouteBinding{route}}, "", now, false)
	proof, err = s.probePlatformServingRouteWithRoots(context.Background(), route, time.Second, roots)
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(proof.TrafficRelease, binding)), "HTTPS traffic proof lost release binding", proof, err)
	excluded := route
	excluded.ExcludedEdgeGroupIDs = []string{s.Config.EdgeGroupID}
	s.recordSyncSuccess(model.EdgeRouteBundle{Version: "excluded", ValidUntil: now.Add(time.Minute), TrafficRelease: binding, Routes: []model.EdgeRouteBinding{excluded}}, "", now, false)
	proof, err = s.probePlatformServingRouteWithRoots(context.Background(), excluded, time.Second, roots)
	testkit.Require(t, !(err != nil || proof.State != routeproof.StateExcluded || proof.AppTrafficDigest != "" || !reflect.DeepEqual(proof.TrafficRelease, binding)), "excluded route did not prove exact negative state", proof, err)
	if _, err = s.probePlatformServingRouteWithRoots(context.Background(), route, time.Second, roots); err == nil {
		t.Fatal("excluded route returned active readiness proof")
	}
	binding = trafficbinding.Clone(binding)
	binding.ReleaseChannel = "shadow"
	s.recordSyncSuccess(model.EdgeRouteBundle{Version: "invalid", ValidUntil: now.Add(time.Minute), TrafficRelease: binding, Routes: []model.EdgeRouteBinding{route}}, "", now, false)
	if _, err = s.probePlatformServingRouteWithRoots(context.Background(), route, time.Second, roots); err == nil {
		t.Fatal("shadow traffic proof accepted")
	}
	if _, err = s.probePlatformServingRoute(context.Background(), route, time.Second); err == nil {
		t.Fatal("untrusted TLS accepted")
	}
	route.Hostname = "other.example.test"
	if _, err = s.probePlatformServingRouteWithRoots(context.Background(), route, time.Second, roots); err == nil {
		t.Fatal("wrong hostname accepted")
	}
}

func TestTrafficServingObservationRequiresExactExclusionProof(t *testing.T) {
	for _, mismatch := range []bool{false, true} {
		s := NewService(config.EdgeConfig{EdgeID: "edge-a", EdgeGroupID: "group-a"}, nil)
		route := model.EdgeRouteBinding{Hostname: "app.example.test", PathPrefix: "/", Status: model.EdgeRouteStatusActive, EdgeGroupID: "group-a", RoutePolicy: model.EdgeRoutePolicyEnabled, ExcludedEdgeIDs: []string{"edge-a"}}
		bundle := model.EdgeRouteBundle{Version: "bound", Routes: []model.EdgeRouteBinding{route}}
		policy := &platformconfig.ReadinessProbePolicy{ProbeIntervalSeconds: 10, ProbeTimeoutSeconds: 1, FactFreshnessSeconds: 60, MaxConcurrency: 1, MaxProbes: 10}
		proofs, err := s.observePlatformServingRoutes(context.Background(), bundle, policy, func(context.Context, model.EdgeRouteBinding, time.Duration) (routeprobe.Proof, error) {
			digest, _ := routeproof.Digest(route)
			now := time.Now().UTC()
			state := routeproof.StateExcluded
			if mismatch {
				state = ""
			}
			return routeprobe.Proof{Digest: digest, Version: bundle.Version, EdgeID: "edge-a", GroupID: "group-a", State: state, CheckedAt: now, ValidUntil: now.Add(time.Minute)}, nil
		})
		if mismatch {
			testkit.Require(t, err != nil, "active proof accepted for excluded route")
		} else if err != nil || len(proofs) != 1 || proofs[0].State != routeproof.StateExcluded {
			t.Fatal("negative exclusion proof was skipped or rejected", proofs, err)
		}
	}
}
