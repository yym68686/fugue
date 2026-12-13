package store

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformcontrol"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
	"fugue/internal/schemamigrate"
	"fugue/internal/testfixture/celldns"
	"fugue/internal/testkit"
)

func pinIdleCell(t *testing.T, f reconfigurationFixture) reconfigurationFixture {
	t.Helper()
	testkit.NoErr(t, schemamigrate.MigratePlatformShadowConsumers(t.Context(), f.s.databaseURL))
	policy := testkit.Must(platformproducer.Decode(f.old))(t)
	policy.Mode = "paused"
	policy.Generation += "-paused"
	f.next = f.save(t, policy)
	f.policy = policy
	r := f.request.ProducerReconfiguration
	r.Operation = "pause_cell"
	full := testkit.Must(f.s.GetPlatformArtifact(r.ServingFull.ArtifactID))(t)
	release := testkit.Must(pgGetPlatformArtifactRelease(context.Background(), f.s.db, r.ServingFull.ReleaseID, false))(t)
	r.VerificationEvidenceHash = testkit.Must(cellTrafficDigest(&storeProjection{}, full, release, celldns.Keys()))(t)
	f.bindKey(t)
	return f
}

func TestCellLifecyclePostgres(t *testing.T) {
	address := os.Getenv("FUGUE_TEST_DATABASE_URL")
	if address == "" {
		t.Skip("disposable PostgreSQL not configured")
	}
	for _, makeFixture := range []func(*testing.T, string) reconfigurationFixture{dnsDependencyFixture, dependencyFixture} {
		t.Run("pause preserves historical releases", func(t *testing.T) {
			f := pinIdleCell(t, makeFixture(t, address))
			original := f.lkg
			original.ExpiresAt = time.Now().UTC().Add(-time.Minute)
			original.CreatedAt = original.ExpiresAt.Add(-time.Hour)
			original = testkit.Must(platformsafety.SignPlatformLKGSnapshot(original, celldns.Keys()))(t)
			original = testkit.Must(pgUpsertPlatformLKGSnapshot(t.Context(), f.s.db, original))(t)
			first := testkit.Must(f.release())(t)
			second := testkit.Must(f.release())(t)
			if first.ID != second.ID || first.FencingToken != second.FencingToken {
				t.Fatal("replay advanced policy")
			}
			full := testkit.Must(pgGetPlatformArtifactRelease(t.Context(), f.s.db, f.request.ProducerReconfiguration.ServingFull.ReleaseID, false))(t)
			if full.VerificationState != model.PlatformArtifactVerificationStateVerified || full.Status != model.PlatformArtifactReleaseStatusActive {
				t.Fatal("pause mutated historical verification")
			}
			after := testkit.Must(f.s.GetPlatformLKG(original.ArtifactKind, original.ScopeKey))(t)
			if after == nil || after.ID != original.ID || after.SnapshotProvenance != original.SnapshotProvenance || after.ExpiresAt.After(time.Now()) {
				t.Fatal("pause refreshed LKG")
			}
			f.policy.Generation += "-resume"
			f.policy.Mode = "serving"
			prior := f.next
			f.next = f.save(t, f.policy)
			r := f.request.ProducerReconfiguration
			r.Operation = "resume_cell"
			r.PreviousPolicy = model.PlatformPublicationPrecondition{ArtifactID: prior.ID, ContentHash: prior.ContentHash, ReleaseID: first.ID, FencingToken: first.FencingToken}
			f.bindKey(t)
			if _, err := f.release(); err == nil {
				t.Fatal("resumed without valid baseline and consumers")
			}
		})
	}
	for _, test := range []string{"configuration", "stale evidence", "stale fence", "frozen"} {
		t.Run(test, func(t *testing.T) {
			f := pinIdleCell(t, dnsDependencyFixture(t, address))
			switch test {
			case "configuration":
				f.policy.Generation += "-different"
				f.policy.RefreshSeconds++
				f.next = f.save(t, f.policy)
			case "stale evidence":
				f.request.ProducerReconfiguration.VerificationEvidenceHash = "sha256:" + strings.Repeat("9", 64)
			case "stale fence":
				f.request.ProducerReconfiguration.PreviousPolicy.FencingToken++
			case "frozen":
				f.freeze(t, f.policy.TargetScope)
			}
			f.bindKey(t)
			if _, err := f.release(); !errors.Is(err, ErrConflict) {
				t.Fatalf("unsafe pause: %v", err)
			}
		})
	}
}

func seedCellLifecycleConsumers(t *testing.T, f reconfigurationFixture) {
	t.Helper()
	s := f.s
	now := time.Now().UTC()
	parent := testkit.Must(s.GetPlatformArtifact(f.lkg.ArtifactID))(t)
	release := testkit.Must(s.GetPlatformArtifactRelease(f.lkg.VerifiedByReleaseID))(t)
	topology, found, err := platformcontrol.DeclaredTrafficConsumerTopology(parent)
	if err != nil || !found {
		t.Fatalf("missing declared topology: %v", err)
	}
	var children []model.PlatformArtifact
	for _, raw := range parent.Content["artifact_ids"].([]any) {
		children = append(children, testkit.Must(s.GetPlatformArtifact(raw.(string)))(t))
	}
	for childIndex, child := range children {
		set := testkit.Must(platformcontrol.BuildExpectedConsumerSet(platformcontrol.ExpectedConsumerSetBuildRequest{ReleaseSetID: parent.ID, ArtifactReleaseID: release.ID, ArtifactKind: child.ArtifactKind, Scope: child.Scope, ScopeKey: child.ScopeKey, Generation: child.Generation, Revision: int64(childIndex + 1), PreparedAt: now, Topology: topology}))(t)
		set = testkit.Must(s.CreatePlatformExpectedConsumerSet(set))(t)
		if len(seedTrustedReleaseHeartbeats(t, s, parent, child, release, set)) == 0 {
			t.Fatal("fixture has no consumers")
		}
	}
}

func continuousMemberCell(t *testing.T, address string) reconfigurationFixture {
	t.Helper()
	f := membershipFixture(t, address)
	p := testkit.Must(platformproducer.Decode(f.old))(t)
	p.Generation = "continuous-members"
	p.Serving.SinglePublication = false
	f.policy = p
	f.old = f.save(t, p)
	_, r, _, _, err := f.s.ReleasePlatformArtifact(f.old.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow"}, testPlatformPrincipal())
	testkit.NoErr(t, err)
	f.request.ProducerReconfiguration.PreviousPolicy = model.PlatformPublicationPrecondition{ArtifactID: f.old.ID, ContentHash: f.old.ContentHash, ReleaseID: r.ID, FencingToken: r.FencingToken}
	f.seedCompletedPublication(t, r.ID, platformproducer.Actor)
	return f
}

func TestCellLifecyclePostgresEvidence(t *testing.T) {
	address := os.Getenv("FUGUE_TEST_DATABASE_URL")
	if address == "" {
		t.Skip("disposable PostgreSQL not configured")
	}
	for _, scenario := range []string{"new gray", "failed gray", "changed version", "fresh consumers", "draft source", "resumption"} {
		t.Run(scenario, func(t *testing.T) {
			base := dependencyFixture
			if scenario == "resumption" {
				base = continuousMemberCell
			}
			f := pinIdleCell(t, base(t, address))
			switch scenario {
			case "fresh consumers":
				seedCellLifecycleConsumers(t, f)
			case "resumption", "draft source":
				paused := testkit.Must(f.release())(t)
				seedCellLifecycleConsumers(t, f)
				r := f.request.ProducerReconfiguration
				r.PreviousPolicy = model.PlatformPublicationPrecondition{ArtifactID: f.next.ID, ContentHash: f.next.ContentHash, ReleaseID: paused.ID, FencingToken: paused.FencingToken}
				r.Operation = "resume_cell"
				f.policy.Generation += "-resumed"
				f.policy.Mode = "serving"
				f.next = f.save(t, f.policy)
				f.bindKey(t)
				if scenario == "draft source" {
					break
				}
				resumed := testkit.Must(f.release())(t)
				if again := testkit.Must(f.release())(t); again.ID != resumed.ID {
					t.Fatal("non-idempotent resume")
				}
				return
			default:
				seedMembershipGray(t, f, scenario != "new gray", false)
				full := testkit.Must(f.s.GetPlatformArtifact(f.lkg.ArtifactID))(t)
				release := testkit.Must(f.s.GetPlatformArtifactRelease(f.lkg.VerifiedByReleaseID))(t)
				tx := testkit.Must(f.s.db.BeginTx(t.Context(), nil))(t)
				defer tx.Rollback()
				state := testkit.Must(f.s.pgRoutingReleaseSetSnapshot(t.Context(), tx, full))(t)
				hash, err := cellTrafficDigest(state, full, release, celldns.Keys())
				testkit.NoErr(t, tx.Rollback())
				if scenario == "new gray" {
					if !errors.Is(err, ErrConflict) {
						t.Fatal("unresolved gray accepted", err)
					}
				} else {
					testkit.NoErr(t, err)
					f.request.ProducerReconfiguration.VerificationEvidenceHash = hash
					f.bindKey(t)
					if scenario == "failed gray" {
						testkit.Must(f.release())(t)
						return
					}
					gray, ok := producerActivePublication(state, full.ScopeKey, "gray")
					if !ok {
						t.Fatal("no gray")
					}
					_, err = f.s.db.Exec(`UPDATE fugue_platform_artifact_releases SET version=version+1 WHERE id=$1`, gray.ID)
					testkit.NoErr(t, err)
				}
			}
			if _, err := f.release(); !errors.Is(err, ErrConflict) {
				t.Fatalf("accepted inconsistent Cell evidence: %v", err)
			}
		})
	}
}

func TestCellConsumerSilence(t *testing.T) {
	now := time.Now().UTC()
	const scope = "authority-cell:cell-example"
	set := model.PlatformExpectedConsumerSet{ScopeKey: scope, Consumers: []model.PlatformExpectedConsumer{{HeartbeatFreshnessSeconds: 180}}}
	for _, shadow := range []bool{false, true} {
		for _, age := range []time.Duration{-time.Minute, 0, time.Minute, 180 * time.Second, 181 * time.Second} {
			state := storeProjection{ExpectedConsumerSets: []model.PlatformExpectedConsumerSet{set}}
			facts := []model.PlatformConsumerInstance{{ScopeKey: scope, LastHeartbeatAt: now.Add(-age), ProbeStatus: "failed"}}
			if shadow {
				state.PlatformShadowConsumers = facts
			} else {
				state.PlatformConsumerInstances = facts
			}
			if cellConsumersQuiet(&state, scope, now) != (age > 180*time.Second) {
				t.Fatalf("shadow=%t age=%v", shadow, age)
			}
			if !cellConsumersQuiet(&state, "authority-cell:cell-other", now) {
				t.Fatal("cross-scope consumer")
			}
		}
	}
}
