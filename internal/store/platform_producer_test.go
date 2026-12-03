package store

import (
	"context"
	"encoding/json"
	"errors"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestPlatformProducerGuard(t *testing.T) { testPlatformProducerGuard(t, "") }
func TestPlatformProducerGuardPostgres(t *testing.T) {
	dsn := os.Getenv("FUGUE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("disposable PostgreSQL not configured")
	}
	u, err := url.Parse(dsn)
	if err != nil || u.Hostname() != "127.0.0.1" || !strings.Contains(u.Path, "fugue_test") {
		t.Fatal("requires disposable loopback PostgreSQL")
	}
	testPlatformProducerGuard(t, dsn)
}

func testPlatformProducerGuard(t *testing.T, dsn string) {
	for _, scenario := range []string{"complete", "retry", "session replacement", "paused", "superseded", "policy frozen", "target frozen", "target changed", "tampered member", "member lineage", "wrong actor", "queued policy freeze", "queued target freeze", "static domains complete", "static domains missing", "static domains invalid", "static complete", "static digest", "static revoked validation", "static binding", "static tampered", "queued static invalidation", "dns query complete", "dns query missing", "dns query invalid", "dns defaults complete", "dns defaults missing", "dns defaults invalid", "dns complete", "dns digest", "dns invalidated", "dns tampered", "dns binding", "dns missing authority", "dns template", "queued dns invalidation"} {
		t.Run(scenario, func(t *testing.T) {
			if strings.HasPrefix(scenario, "queued") && dsn == "" {
				t.Skip("real PostgreSQL queue")
			}
			s := New(dsn)

			s = platformStatePostgresFixture(t)
			if historyPhase(t, s) != "capability" {
				t.Fatal("producer business guard fixture must exercise the capability phase")
			}

			configureTestPlatformArtifactSigning(s)

			if _, err := s.db.Exec(`UPDATE fugue_platform_release_lanes SET frozen=false WHERE scope_key IN ('global','platform-config-producer')`); err != nil {
				t.Fatal(err)
			}

			since := time.Now().UTC()
			principal := model.Principal{ActorType: model.ActorTypeBootstrap, ActorID: platformproducer.Actor, Scopes: map[string]struct{}{"platform.admin": {}}}
			var static, dnsInput model.PlatformArtifact
			dnsCase := strings.Contains(scenario, "dns")
			{
				gen := model.NewID("static")
				i := platformconfig.PlatformIntent{SchemaVersion: platformconfig.SchemaVersion, Scope: "global", Generation: gen, Routes: []platformconfig.RouteIntent{{Hostname: "static.example.test", UpstreamURL: "http://static:8080", Enabled: true}}}
				if scenario == "static domains complete" || scenario == "static domains invalid" {
					i.ApplicationDomains = &platformconfig.ApplicationDomainsIntent{AppBaseDomain: "example.test", ReservedHostnames: []string{}, DefaultDNSTTL: 180}
					if scenario == "static domains invalid" {
						i.ApplicationDomains.DefaultDNSTTL = 0
					}
				}
				if dnsCase {
					i.DNSConsumers = []platformconfig.DNSConsumerIntent{{NodeID: "dns-a", EdgeGroupID: "edge-group-a", Zones: []string{"example.test"}, ProbeLabel: "probe", ProbeTTL: 60}}
				}
				raw, _ := json.Marshal(i)
				var content map[string]any
				json.Unmarshal(raw, &content)
				var err error
				static, err = s.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindPlatformIntent, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: "global"}, Generation: gen, Content: content})
				if err != nil {
					t.Fatal(err)
				}
				static, err = s.ValidatePlatformArtifact(static.ID, []model.PlatformArtifactValidationResult{{Name: "static", Pass: true}})
				if err != nil {
					t.Fatal(err)
				}
			}
			if dnsCase {
				gen := model.NewID("dns-policy")
				probe := &platformconfig.ReadinessProbePolicy{ProbeIntervalSeconds: 30, ProbeTimeoutSeconds: 5, FactFreshnessSeconds: 120, MaxConcurrency: 8, MaxProbes: 4096}
				p := platformproducer.ProjectionPolicyInput{SchemaVersion: platformconfig.SchemaVersion, Generation: gen, Scope: "global", Authorities: []platformconfig.DNSAuthorityPolicy{{NodeID: "dns-a", Zone: "example.test", Nameservers: []string{"ns.example.test"}, TTLSeconds: 60, RefreshSeconds: 300, RetrySeconds: 60, ExpireSeconds: 3600}}, Clients: []platformconfig.DNSClientPolicy{{NodeID: "dns-a", Rules: []platformconfig.DNSClientRule{}}}, DNSReadiness: probe, TLSReadiness: probe, Cohorts: []platformconfig.TrafficRolloutCohort{{ID: "all", EdgeGroupIDs: []string{"edge-group-a"}}}}
				if scenario == "dns defaults complete" || scenario == "dns defaults invalid" {
					minimum, stale := 2, 90
					rules := []platformconfig.RoutePolicyConstraint{}
					states := []platformconfig.DNSRouteStateConstraint{}
					p.MinimumHealthyEdges = &minimum
					p.MaxStaleSeconds = &stale
					p.RouteConstraints = &rules
					p.DNSRouteStateConstraints = &states
					if scenario == "dns defaults invalid" {
						minimum = 0
					}
				}
				if scenario == "dns query complete" || scenario == "dns query invalid" {
					p.DNSQueryPolicy = &platformconfig.DNSQueryPolicy{RankingMode: "active", PreferenceMode: "runtime_locality", ECSEnabled: true, ExplorationPercent: 5, SwitchCooldownSeconds: 1800, MinimumTTLSeconds: 60, MaximumTTLSeconds: 120}
					if scenario == "dns query invalid" {
						p.DNSQueryPolicy.RankingMode = "shell"
					}
				}
				if scenario == "dns missing authority" {
					p.Authorities = nil
				}
				raw, _ := json.Marshal(p)
				var content map[string]any
				json.Unmarshal(raw, &content)
				var err error
				dnsInput, err = s.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindPolicySnapshot, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: "global"}, Generation: gen, Content: content})
				if err != nil {
					t.Fatal(err)
				}
				dnsInput, err = s.ValidatePlatformArtifact(dnsInput.ID, []model.PlatformArtifactValidationResult{{Name: "dns", Pass: true}})
				if err != nil {
					t.Fatal(err)
				}
			}
			makePolicy := func(mode string) model.PlatformArtifactRelease {
				gen := model.NewID("producer-policy")
				policy := platformproducer.Policy{SchemaVersion: platformproducer.Schema, Generation: gen, Mode: mode, InputSource: "business-static-intent", StaticIntentArtifactID: static.ID, StaticIntentDigest: static.ContentHash, RequireApplicationDomains: strings.HasPrefix(scenario, "static domains"), TargetScope: "global", IntervalSeconds: 30, RefreshSeconds: 120}
				if scenario == "static digest" {
					policy.StaticIntentDigest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
				}
				if dnsCase {
					policy.RequireDNSQueryPolicy = strings.HasPrefix(scenario, "dns query")
					policy.RequireRouteDefaults = strings.HasPrefix(scenario, "dns defaults")
					policy.DNSPolicyArtifactID = dnsInput.ID
					policy.DNSPolicyDigest = dnsInput.ContentHash
					policy.HostedZoneTemplates = []platformproducer.HostedZoneTemplate{{NodeID: "dns-a", TemplateZone: "example.test"}}
					if scenario == "dns digest" {
						policy.DNSPolicyDigest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
					}
					if scenario == "dns template" {
						policy.HostedZoneTemplates[0].TemplateZone = "other.test"
					}
				}
				raw, _ := json.Marshal(policy)
				var content map[string]any
				json.Unmarshal(raw, &content)
				a, err := s.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindPolicySnapshot, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: platformproducer.Scope}, Generation: gen, Content: content})
				if err != nil {
					t.Fatal(err)
				}
				a, err = s.ValidatePlatformArtifact(a.ID, []model.PlatformArtifactValidationResult{{Name: "policy", Pass: true}})
				if err != nil {
					t.Fatal(err)
				}
				_, r, _, _, err := s.ReleasePlatformArtifact(a.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow"}, principal)
				if err != nil {
					t.Fatal(err)
				}
				return r
			}
			authority := makePolicy("shadow")
			// Capability retains the original shadow policy publication behavior
			// in both stores. A wrong static/DNS digest must still be refused by
			// the actual producer guard below, without a produced release/message.
			// Strict dependency/pin admission belongs to the separate enforced
			// phase and its real PostgreSQL history-phase tests.
			gen := model.NewID("producer-input")
			compiled, err := platformconfig.Compile(platformconfig.CompileRequest{Intent: platformconfig.PlatformIntent{Generation: gen, Scope: "global"}, Policy: platformconfig.PolicySnapshot{Generation: gen, Scope: "global"}})
			if err != nil {
				t.Fatal(err)
			}
			prepareCompiledInputPin(t, s, compiled)
			if _, _, err := s.EnsurePlatformArtifact(compiled.PolicyArtifact); err != nil {
				t.Fatal(err)
			}
			ids := []string{}
			for i, child := range []model.PlatformArtifact{compiled.RouteArtifact, compiled.DNSArtifact, compiled.TLSArtifact} {
				if scenario == "member lineage" && i == 1 {
					child.Metadata["intent_digest"] = "sha256:wrong"
				}
				stored, err := s.CreatePlatformArtifact(child)
				if err != nil {
					t.Fatal(err)
				}
				stored, err = s.ValidatePlatformArtifact(stored.ID, []model.PlatformArtifactValidationResult{{Name: "compiler", Pass: true}})
				if err != nil {
					t.Fatal(err)
				}
				ids = append(ids, stored.ID)
			}
			// An older shadow is already active; the producer publishes a new
			// immutable generation rather than re-releasing that same generation.
			base := platformconfig.BuildReleaseSetArtifact(compiled.ReleaseSet, ids, time.Now().UTC())
			base.Generation = model.NewID("baseline")
			base.Content["generation"] = base.Generation
			base, err = s.CreatePlatformArtifact(base)
			if err != nil {
				t.Fatal(err)
			}
			base, err = s.ValidatePlatformArtifact(base.ID, []model.PlatformArtifactValidationResult{{Name: "compiler", Pass: true}})
			if err != nil {
				t.Fatal(err)
			}
			_, baseline, _, _, err := s.ReleasePlatformArtifact(base.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow"}, principal)
			if err != nil {
				t.Fatal(err)
			}
			parent := platformconfig.BuildReleaseSetArtifact(compiled.ReleaseSet, ids, time.Now().UTC())
			parent.Metadata[platformproducer.PolicyReleaseMetadata] = authority.ID
			parent.Metadata[platformproducer.SourceDigestMetadata] = "sha256:source"
			parent.Metadata[platformproducer.StaticIntentIDMetadata] = static.ID
			parent.Metadata[platformproducer.StaticIntentDigestMetadata] = static.ContentHash
			if scenario == "static binding" {
				delete(parent.Metadata, platformproducer.StaticIntentIDMetadata)
			}
			if dnsCase {
				parent.Metadata[platformproducer.DNSPolicyIDMetadata] = dnsInput.ID
				parent.Metadata[platformproducer.DNSPolicyDigestMetadata] = dnsInput.ContentHash
				if scenario == "dns binding" {
					delete(parent.Metadata, platformproducer.DNSPolicyIDMetadata)
				}
			}
			parent, err = s.CreatePlatformArtifact(parent)
			if err != nil {
				t.Fatal(err)
			}
			parent, err = s.ValidatePlatformArtifact(parent.ID, []model.PlatformArtifactValidationResult{{Name: "compiler", Pass: true}})
			if err != nil {
				t.Fatal(err)
			}
			freeze := func(scope string) {
				key := platformsafety.ReleaseLaneKey(model.PlatformArtifactKindReleaseSet, scope, "shadow")
				if scope == platformproducer.Scope {
					key = platformsafety.ReleaseLaneKey(model.PlatformArtifactKindPolicySnapshot, scope, "shadow")
				}

				if _, err := s.db.Exec(`UPDATE fugue_platform_release_lanes SET frozen=true WHERE lane_key=$1`, key); err != nil {
					t.Fatal(err)
				}

			}
			switch scenario {
			case "dns invalidated":
				if _, err := s.ValidatePlatformArtifact(dnsInput.ID, []model.PlatformArtifactValidationResult{{Name: "invalid", Pass: false, Severity: model.RobustnessSeverityBlockPublish}}); err != nil {
					t.Fatal(err)
				}
			case "dns tampered":

				if _, err := s.db.Exec(`UPDATE fugue_platform_artifacts SET content_json=content_json || '{"tampered":true}'::jsonb WHERE id=$1`, dnsInput.ID); err != nil {
					t.Fatal(err)
				}

			case "static revoked validation":
				if _, err := s.ValidatePlatformArtifact(static.ID, []model.PlatformArtifactValidationResult{{Name: "invalidated", Pass: false, Severity: model.RobustnessSeverityBlockPublish}}); err != nil {
					t.Fatal(err)
				}
			case "static tampered":

				if _, err := s.db.Exec(`UPDATE fugue_platform_artifacts SET content_json=content_json || '{"tampered":true}'::jsonb WHERE id=$1`, static.ID); err != nil {
					t.Fatal(err)
				}

			case "paused":
				makePolicy("paused")
			case "superseded":
				makePolicy("shadow")
			case "policy frozen":
				freeze(platformproducer.Scope)
			case "target frozen":
				freeze("global")
			case "target changed":
				if _, _, _, _, err := s.ReleasePlatformArtifact(parent.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow", IdempotencyKey: model.NewID("manual-replacement")}, principal); err != nil {
					t.Fatal(err)
				}
			case "tampered member":

				if _, err := s.db.Exec(`UPDATE fugue_platform_artifacts SET content_json=content_json || '{"tampered":true}'::jsonb WHERE id=$1`, ids[1]); err != nil {
					t.Fatal(err)
				}

			case "wrong actor":
				principal.ActorID = "another-producer"
			}
			before, err := s.ListPlatformReleaseMessages(model.PlatformArtifactKindReleaseSet, "global", since, 200)
			if err != nil {
				t.Fatal(err)
			}
			publish := func() error {
				_, _, _, _, err := s.ReleaseProducedPlatformArtifact(parent.ID, authority.ID, baseline.ID, principal)
				return err
			}
			if scenario == "session replacement" {
				testProducerPublicationSessionReplacement(t, s, parent, authority, baseline, principal)
				return
			}
			if strings.HasPrefix(scenario, "queued") {
				scope := "global"
				if scenario == "queued policy freeze" {
					scope = platformproducer.Scope
				}
				tx, err := s.db.BeginTx(context.Background(), nil)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				if err = pgLockPromotionScope(context.Background(), tx, scope, true); err != nil {
					t.Fatal(err)
				}
				done := make(chan error, 1)
				go func() { done <- publish() }()
				deadline := time.Now().Add(5 * time.Second)
				for {
					var n int
					if err = s.db.QueryRow(`SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND wait_event='advisory'`).Scan(&n); err != nil {
						t.Fatal(err)
					}
					if n > 0 {
						break
					}
					if time.Now().After(deadline) {
						t.Fatal("producer did not acquire scope locks before mutable reads")
					}
					time.Sleep(10 * time.Millisecond)
				}
				if scenario == "queued dns invalidation" {
					if _, err = tx.Exec(`UPDATE fugue_platform_artifacts SET status='invalid' WHERE id=$1`, dnsInput.ID); err != nil {
						t.Fatal(err)
					}
				} else if scenario == "queued static invalidation" {
					if _, err = tx.Exec(`UPDATE fugue_platform_artifacts SET status='invalid' WHERE id=$1`, static.ID); err != nil {
						t.Fatal(err)
					}
				} else {
					if _, err = tx.Exec(`UPDATE fugue_platform_release_lanes SET frozen=true WHERE scope_key=$1 AND release_channel='shadow'`, scope); err != nil {
						t.Fatal(err)
					}
				}
				if err = tx.Commit(); err != nil {
					t.Fatal(err)
				}
				select {
				case err = <-done:
					if !errors.Is(err, ErrConflict) {
						t.Fatal("queued producer ignored freeze", err)
					}
				case <-time.After(10 * time.Second):
					t.Fatal("producer deadlocked")
				}
			} else {
				err = publish()
			}
			after, e := s.ListPlatformReleaseMessages(model.PlatformArtifactKindReleaseSet, "global", since, 200)
			if e != nil {
				t.Fatal(e)
			}
			if scenario == "complete" || scenario == "retry" || scenario == "static complete" || scenario == "static domains complete" || scenario == "dns complete" || scenario == "dns defaults complete" || scenario == "dns query complete" {
				if err != nil || len(after) != len(before)+1 {
					t.Fatal("valid production failed", err)
				}
				if scenario == "retry" {
					if err = publish(); err != nil {
						t.Fatal("retry not idempotent", err)
					}
					again, _ := s.ListPlatformReleaseMessages(model.PlatformArtifactKindReleaseSet, "global", since, 200)
					if !reflect.DeepEqual(after, again) {
						t.Fatal("retry added another release")
					}
				}
			} else if !strings.HasPrefix(scenario, "queued") && !errors.Is(err, ErrConflict) || scenario != "complete" && scenario != "retry" && scenario != "static complete" && scenario != "static domains complete" && scenario != "dns complete" && scenario != "dns defaults complete" && scenario != "dns query complete" && !reflect.DeepEqual(before, after) {
				t.Fatal("failed producer mutated ledger", err)
			}
		})
	}
}

func testProducerPublicationSessionReplacement(t *testing.T, s *Store, parent model.PlatformArtifact, authority, baseline model.PlatformArtifactRelease, principal model.Principal) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	publish := func(ctx context.Context) (model.PlatformArtifactRelease, error) {
		_, r, _, _, err := s.ReleaseProducedPlatformArtifactContext(ctx, parent.ID, authority.ID, baseline.ID, principal)
		return r, err
	}
	otherScope := platformproducer.Scope + ":cell-other"
	if held, err := s.WithPlatformProducerScope(ctx, otherScope, func(wrong context.Context, _ func() error) error {
		if _, err := publish(wrong); !errors.Is(err, ErrConflict) {
			t.Fatalf("wrong-scope lock permitted publication: %v", err)
		}
		return nil
	}); !held || err != nil {
		t.Fatalf("wrong-scope test election failed: held=%t err=%v", held, err)
	}
	if held, err := s.WithPlatformProducerScope(ctx, platformproducer.Scope, func(old context.Context, check func() error) error {
		if held, err := s.WithAdvisoryLock(ctx, platformproducer.Actor, nil); held || err != nil {
			t.Fatalf("compatibility lock failed to exclude a previous binary: held=%t err=%v", held, err)
		}
		if err := check(); err != nil {
			t.Fatal(err)
		}
		session := old.Value(producerPublicationSessionKey{}).(producerPublicationSession)
		var pid int
		if err := session.conn.QueryRowContext(old, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
			t.Fatal(err)
		}
		var ended bool
		if err := s.db.QueryRowContext(ctx, `SELECT pg_terminate_backend($1,5000)`, pid).Scan(&ended); err != nil || !ended {
			t.Fatalf("terminate old lock session: terminated=%t err=%v", ended, err)
		}
		if _, err := publish(old); err == nil {
			t.Fatal("lost session published through the pool")
		}
		if _, err := s.ValidatePlatformArtifactContext(old, parent.ID, []model.PlatformArtifactValidationResult{{Name: "stale", Pass: false}}); err == nil {
			t.Fatal("lost session could change validation through the pool")
		}
		draft := model.PlatformArtifact{
			ArtifactKind: model.PlatformArtifactKindPolicySnapshot, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: "global"},
			Generation: model.NewID("stale-producer"), Content: map[string]any{"test": true},
		}
		if _, _, err := s.EnsurePlatformArtifactContext(old, draft); err == nil {
			t.Fatal("lost session could sign a draft through the pool")
		}
		if err := check(); err == nil {
			t.Fatal("scheduler would continue using its dead session")
		}
		_, active, found, err := s.GetActivePlatformArtifact(parent.ArtifactKind, parent.ScopeKey, "shadow")
		if err != nil || !found || active.ID != baseline.ID {
			t.Fatalf("old round changed the active publication: found=%t active=%s err=%v", found, active.ID, err)
		}
		if held, err := s.WithPlatformProducerScope(ctx, platformproducer.Scope, func(next context.Context, _ func() error) error {
			r, err := publish(next)
			if err != nil || r.ArtifactID != parent.ID || r.FencingToken != baseline.FencingToken+1 {
				t.Fatalf("replacement could not continue from exact predecessor %s: release=%+v err=%v", baseline.ID, r, err)
			}
			retry, err := publish(next)
			if err != nil || retry.ID != r.ID {
				t.Fatalf("replacement replay changed release: id=%s want=%s err=%v", retry.ID, r.ID, err)
			}
			return nil
		}); !held || err != nil {
			t.Fatalf("replacement election failed: held=%t err=%v", held, err)
		}
		return nil
	}); !held || err != nil {
		t.Fatalf("initial election failed: held=%t err=%v", held, err)
	}
}
