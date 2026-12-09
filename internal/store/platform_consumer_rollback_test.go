package store

import (
	"context"
	"errors"
	"fmt"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
	"fugue/internal/testkit"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestTrafficConsumerRollback(t *testing.T) { testTrafficConsumerRollback(t, "") }
func TestTrafficConsumerRollbackPostgres(t *testing.T) {
	address := os.Getenv("FUGUE_TEST_DATABASE_URL")
	if address == "" {
		t.Skip("set disposable test database")
	}
	u, err := url.Parse(address)
	testkit.Require(t, !(err != nil || u.Hostname() != "127.0.0.1" || !strings.Contains(u.Path, "fugue_test")), "requires disposable loopback database")
	testTrafficConsumerRollback(t, address)
}

func testTrafficConsumerRollback(t *testing.T, address string) {
	for _, scenario := range []string{"same lane", "cross lane", "dns member", "tls member", "newer other channel", "replayed sequence", "replayed nonce", "older time", "wrong fence", "wrong generation", "ordinary message", "tampered child", "frozen", "superseded", "new topology", "removed cohort", "queued revocation", "shadow transition", "shadow replayed sequence", "shadow replayed nonce", "shadow older time", "shadow tampered child", "shadow frozen", "shadow new topology", "shadow removed cohort", "shadow superseded"} {
		t.Run(scenario, func(t *testing.T) {
			fromShadow := strings.HasPrefix(scenario, "shadow ")
			scenario = strings.TrimPrefix(scenario, "shadow ")
			if scenario == "queued revocation" && address == "" {
				t.Skip("Postgres concurrency")
			}
			s := New(address)

			s = platformStatePostgresFixture(t)

			configureTestPlatformArtifactSigning(s)

			scope := "rollback-" + model.NewID("test")
			old := preparePromotionFixture(t, s, scope)
			now := time.Now().UTC()
			compiled, err := platformconfig.Compile(platformconfig.CompileRequest{Intent: platformconfig.PlatformIntent{Generation: "new-intent", Scope: scope, Routes: []platformconfig.RouteIntent{{Hostname: "app.example.test", UpstreamURL: "http://new-origin:8080", Enabled: true}}}, Policy: platformconfig.PolicySnapshot{Generation: "policy", Scope: scope, TrafficRolloutCohorts: []platformconfig.TrafficRolloutCohort{{ID: "test", EdgeGroupIDs: []string{"edge-group-a"}}}}, RuntimeSnapshot: platformconfig.RuntimeSnapshot{CapturedAt: &now}})
			mustNoErr(t, err)
			prepareCompiledInputPin(t, s, compiled)
			children := []model.PlatformArtifact{}
			for _, a := range []model.PlatformArtifact{compiled.RouteArtifact, compiled.DNSArtifact, compiled.TLSArtifact} {
				a, err = s.CreatePlatformArtifact(a)
				mustNoErr(t, err)
				a, err = s.ValidatePlatformArtifact(a.ID, []model.PlatformArtifactValidationResult{{Name: "compiler", Pass: true}})
				mustNoErr(t, err)
				children = append(children, a)
			}
			parent, err := s.CreatePlatformArtifact(platformconfig.BuildReleaseSetArtifact(compiled.ReleaseSet, []string{children[0].ID, children[1].ID, children[2].ID}, now))
			mustNoErr(t, err)
			parent, err = s.ValidatePlatformArtifact(parent.ID, []model.PlatformArtifactValidationResult{{Name: "compiler", Pass: true}})
			mustNoErr(t, err)
			candidateChannel := "gray"
			if fromShadow {
				candidateChannel = "shadow"
			}
			_, release, _, _, err := s.ReleasePlatformArtifact(parent.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: candidateChannel, CanaryRuleRef: "cohort=test"}, testPlatformPrincipal())
			mustNoErr(t, err)
			newer := promotionFixture{parent: parent, release: release}
			for i, child := range children {
				set := clonePlatformExpectedConsumerSet(old.sets[i])
				set.ReleaseSetID = parent.ID
				set.ExpectedGeneration = child.Generation
				for j := range set.Consumers {
					set.Consumers[j].ExpectedGeneration = child.Generation
				}
				newer.sets = append(newer.sets, set)
				consumer := old.consumers[i]
				consumer.GenerationSequence = child.GenerationSequence
				consumer.DesiredGeneration = child.Generation
				consumer.ActualGeneration = child.Generation
				newer.consumers = append(newer.consumers, consumer)
			}
			if fromShadow {
				// Model a newly enrolled consumer that has only observed shadow;
				// the fixture's established serving publication remains selected.

				_, err = s.db.Exec(`DELETE FROM fugue_platform_consumer_instances WHERE scope_key=$1`, scope)

				mustNoErr(t, err)
			}
			reportTrafficLKGFixture(t, s, newer)
			channel := "gray"
			if scenario == "cross lane" {
				channel = "full"
			}
			rollback := old.release
			if !fromShadow {
				var message model.PlatformReleaseMessage
				_, rollback, message, _, err = s.RollbackPlatformArtifact(parent.ID, model.PlatformArtifactRollbackRequest{ReleaseChannel: channel, ToGeneration: old.parent.Generation, CanaryRuleRef: "cohort=test", Reason: "recover previous verified artifact"}, testPlatformPrincipal())
				testkit.Require(t, !(err != nil || message.MessageType != model.PlatformReleaseMessageTypeRollback), "fixture lacks explicit rollback", err)
			} else if !release.ReleasedAt.After(rollback.ReleasedAt) {
				t.Fatal("shadow observation must be newer than the selected serving publication")
			}
			memberIndex := 0
			if scenario == "dns member" {
				memberIndex = 1
			}
			if scenario == "tls member" {
				memberIndex = 2
			}
			set := clonePlatformExpectedConsumerSet(old.sets[memberIndex])
			set.ID = model.NewID("rollback-set")
			set.Revision += 100
			set.ArtifactReleaseID = rollback.ID
			if scenario == "removed cohort" {
				for i := range set.Consumers {
					set.Consumers[i].Cohort = "edge-group-outside"
				}
			}
			set, err = s.CreatePlatformExpectedConsumerSet(set)
			mustNoErr(t, err)
			facts, err := s.ListPlatformConsumers(set.ArtifactKind, scope)
			testkit.Require(t, !(err != nil || len(facts) != 1), "consumer fixture", err)
			previous := facts[0]
			keys := platformcontrol.PlatformComponentIdentityKeyring{ActiveKeyID: "key", Keys: map[string]string{"key": "synthetic-rollback-identity"}}
			claims := platformcontrol.PlatformComponentIdentityClaims{CredentialID: "credential", TokenID: "token", Component: previous.Component, NodeID: previous.NodeID, ScopeKey: scope, ArtifactKinds: []string{previous.ArtifactKind}}
			now = time.Now().UTC()
			token, err := platformcontrol.IssuePlatformComponentIdentity(keys, claims, now, time.Minute)
			mustNoErr(t, err)
			claims, err = platformcontrol.ParsePlatformComponentIdentity(keys, token, now)
			mustNoErr(t, err)
			h := platformcontrol.PlatformConsumerHeartbeatEnvelope{ConsumerID: previous.ConsumerID, Component: previous.Component, NodeID: previous.NodeID, ArtifactKind: previous.ArtifactKind, ScopeKey: scope, ReleaseSetID: old.parent.ID, ExpectedConsumerSetID: set.ID, FencingToken: rollback.FencingToken, ProtocolVersion: "v1", SchemaVersion: "v1", Sequence: previous.Sequence + 1, IssuedAt: now, Nonce: fmt.Sprintf("%032d", now.UnixNano()), GenerationSequence: old.consumers[memberIndex].GenerationSequence, DesiredGeneration: set.ExpectedGeneration, ActualGeneration: set.ExpectedGeneration, LKGGeneration: set.ExpectedGeneration, ApplyStatus: "applied", ProbeStatus: "passed"}
			switch scenario {
			case "replayed sequence":
				h.Sequence = previous.Sequence
			case "replayed nonce":
				h.Nonce = previous.Nonce
			case "older time":
				h.IssuedAt = previous.IssuedAt.Add(-time.Second)
			case "wrong fence":
				h.FencingToken++
			case "wrong generation":
				h.GenerationSequence = 0
			}
			h.EvidenceHash, err = platformcontrol.ComputePlatformConsumerHeartbeatEvidenceHash(h)
			mustNoErr(t, err)
			if scenario == "new topology" {
				changed := clonePlatformExpectedConsumerSet(set)
				changed.ID += "-new"
				changed.Revision++
				changed.TopologyRevision += "-new"
				if _, err = s.CreatePlatformExpectedConsumerSet(changed); err != nil {
					t.Fatal(err)
				}
			}
			if scenario == "superseded" {
				if _, _, _, _, err = s.RollbackPlatformArtifact(parent.ID, model.PlatformArtifactRollbackRequest{ReleaseChannel: channel, ToGeneration: old.parent.Generation, CanaryRuleRef: "cohort=test", Reason: "newer rollback authority"}, testPlatformPrincipal()); err != nil {
					t.Fatal(err)
				}
			}
			if scenario == "newer other channel" {
				if _, _, _, _, err = s.RollbackPlatformArtifact(parent.ID, model.PlatformArtifactRollbackRequest{ReleaseChannel: "full", ToGeneration: parent.Generation, Reason: "newer full authority supersedes earlier gray"}, testPlatformPrincipal()); err != nil {
					t.Fatal(err)
				}
			}

			switch scenario {
			case "ordinary message":
				_, err = s.db.Exec(`UPDATE fugue_platform_release_messages SET message_type='release' WHERE release_id=$1`, rollback.ID)
			case "tampered child":
				_, err = s.db.Exec(`UPDATE fugue_platform_artifacts SET content_json=content_json||'{"tampered":true}'::jsonb WHERE scope_key=$1 AND generation=$2`, scope, h.DesiredGeneration)
			case "frozen":
				_, err = s.db.Exec(`UPDATE fugue_platform_release_lanes SET frozen=true WHERE lane_key=$1`, rollback.LaneKey)
			}
			mustNoErr(t, err)

			accept := func() error {
				_, err := s.AcceptTrustedPlatformConsumerHeartbeat(claims, set.ID, h, time.Now().UTC(), platformcontrol.PlatformConsumerHeartbeatValidationPolicy{})
				return err
			}
			if scenario == "queued revocation" {
				tx, txerr := s.db.BeginTx(context.Background(), nil)
				testkit.Require(t, txerr == nil, txerr)
				defer tx.Rollback()
				mustNoErr(t, pgLockPromotionScope(context.Background(), tx, scope, false))
				done := make(chan error, 1)
				go func() { done <- accept() }()
				deadline := time.Now().Add(5 * time.Second)
				for {
					var count int
					mustNoErr(t, s.db.QueryRow(`SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND wait_event='advisory'`).Scan(&count))
					if count > 0 {
						break
					}
					testkit.Require(t, !time.Now().After(deadline), "rollback failed to serialize")
					time.Sleep(10 * time.Millisecond)
				}
				if _, err := tx.Exec(`UPDATE fugue_platform_release_lanes SET frozen=true WHERE lane_key=$1`, rollback.LaneKey); err != nil {
					t.Fatal(err)
				}
				mustNoErr(t, tx.Commit())
				select {
				case err = <-done:
				case <-time.After(10 * time.Second):
					t.Fatal("rollback stuck")
				}
			} else {
				err = accept()
			}
			after, readErr := s.ListPlatformConsumers(set.ArtifactKind, scope)
			testkit.Require(t, readErr == nil, readErr)
			if scenario != "same lane" && scenario != "cross lane" && scenario != "dns member" && scenario != "tls member" && scenario != "transition" {
				testkit.Require(t, !(err == nil || !reflect.DeepEqual(facts, after)), "rejected rollback mutated consumer fact", err)
				if strings.HasPrefix(scenario, "replayed") || scenario == "older time" {
					testkit.Require(t, errors.Is(err, platformcontrol.ErrPlatformConsumerHeartbeatReplay), "rollback weakened replay validation", err)
				}
				return
			}
			testkit.Require(t, !(err != nil || len(after) != 1 || after[0].GenerationSequence != h.GenerationSequence || after[0].Sequence != h.Sequence || after[0].FencingToken != h.FencingToken || after[0].ExpectedConsumerSetID != set.ID), "authorized rollback did not converge", err)
			testkit.Require(t, errors.Is(accept(), platformcontrol.ErrPlatformConsumerHeartbeatReplay), "replayed rollback accepted")
			h.Sequence++
			h.IssuedAt = time.Now().UTC()
			h.Nonce = fmt.Sprintf("%032d", h.IssuedAt.UnixNano())
			h.EvidenceHash, _ = platformcontrol.ComputePlatformConsumerHeartbeatEvidenceHash(h)
			mustNoErr(t, accept())
		})
	}
}
