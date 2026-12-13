package api

import (
	"context"
	"encoding/json"
	"errors"
	"fugue/internal/model"
	"fugue/internal/platformcontrol"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"net/http"
	"reflect"
	"testing"
	"time"
)

func TestConsumerReadsDiscardMixedParentAuthority(t *testing.T) {
	for _, endpoint := range []string{"assignment", "parent", "child"} {
		for _, scenario := range []string{"stabilizes", "keeps-changing", "fresh-read-unavailable"} {
			t.Run(endpoint+"/"+scenario, func(t *testing.T) {
				s, _, parent, _ := retainedTrafficAPIFixture(t)
				claims := platformcontrol.PlatformComponentIdentityClaims{Component: model.PlatformConsumerComponentEdgeWorker, NodeID: "edge-a", ScopeKey: "global", ArtifactKinds: []string{model.PlatformArtifactKindEdgeRouteBundle}}
				initial, err := s.resolvePlatformConsumerAssignments(claims)
				testkit.Require(t, !(err != nil || len(initial) == 0), "fixture has no assignment", err)
				wanted := initial[0]
				artifactID := parent.ID
				if endpoint == "child" {
					artifactID = wanted.Artifact.ID
				}
				sessions := 0
				factory := func() func(string) (model.PlatformArtifact, error) {
					sessions++
					parentReads := 0
					load := s.store.NewPlatformArtifactReadSession()
					return func(id string) (model.PlatformArtifact, error) {
						artifact, err := load(id)
						if id == parent.ID && err == nil {
							parentReads++
							if parentReads == 2 {
								if scenario == "fresh-read-unavailable" {
									return model.PlatformArtifact{}, errors.New("synthetic fresh read outage")
								}
								if sessions == 1 || scenario == "keeps-changing" {
									artifact.UpdatedAt = artifact.UpdatedAt.Add(time.Second)
								}
							}
						}
						return artifact, err
					}
				}
				if endpoint == "assignment" {
					items, _, err := s.readCheckedConsumerAssignments(t.Context(), claims, false, time.Now(), factory)
					testkit.Require(t, (err == nil && len(items) > 0) == (scenario == "stabilizes"), "unexpected assignment result", len(items), err)
				} else {
					item, status, message := s.readCheckedConsumerArtifact(t.Context(), claims, artifactID, wanted.Assignment.ExpectedConsumerSetID, factory)
					if scenario == "stabilizes" {
						testkit.Require(t, !(status != http.StatusOK || item.Artifact.ID != artifactID || !reflect.DeepEqual(item.Assignment, wanted.Assignment) || !reflect.DeepEqual(item.Release, wanted.Release)), "fresh result lost exact artifact or assignment", status, message)
					} else if status != http.StatusServiceUnavailable || item.Artifact.ID != "" {
						t.Fatal("unstable authority disclosed artifact", status, message)
					}
				}
				wantSessions := 2
				if scenario == "fresh-read-unavailable" {
					wantSessions = 1
				}
				testkit.Requiref(t, sessions == wantSessions, "made %d sessions, want %d", sessions, wantSessions)
			})
		}
	}
}

func assignmentReadStageCounts(t *testing.T, s *Server) map[string]uint64 {
	t.Helper()
	value := testkit.Must(s.OperationSnapshot(context.Background()))(t)
	raw := testkit.Must(json.Marshal(value))(t)
	var snapshot struct {
		Stages []struct {
			Stage string `json:"stage"`
			Count uint64 `json:"count"`
		} `json:"stages"`
	}
	mustNoErr(t, json.Unmarshal(raw, &snapshot))
	out := map[string]uint64{}
	for _, row := range snapshot.Stages {
		out[row.Stage] = row.Count
	}
	return out
}

func TestConsumerAssignmentReadRetriesCompleteVerificationTransition(t *testing.T) {
	for _, servingOnly := range []bool{false, true} {
		t.Run(map[bool]string{false: "all", true: "serving"}[servingOnly], func(t *testing.T) {
			f := setupAgentAuthorityFixture(t)
			s := f.s
			claims := platformcontrol.PlatformComponentIdentityClaims{Component: model.PlatformConsumerComponentEdgeWorker, NodeID: "edge-a", ScopeKey: "global", ArtifactKinds: []string{model.PlatformArtifactKindEdgeRouteBundle, model.PlatformArtifactKindCaddyRouteConfig}}
			_, gray, found, err := s.store.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "gray")
			testkit.Require(t, !(err != nil || !found || gray.VerificationState == "verified"), "fixture must start unverified", gray, err)
			sessions := 0
			verified := false
			factory := func() func(string) (model.PlatformArtifact, error) {
				sessions++
				load := s.store.NewPlatformArtifactReadSession()
				parentReads := 0
				return func(id string) (model.PlatformArtifact, error) {
					a, err := load(id)
					if id == f.compiled.ReleaseArtifact.ID {
						parentReads++
					}
					// Mutate after discovery captured the gray release envelope
					// and before the final gray lookup. In serving-only mode
					// there is no preliminary read of the shared shadow parent.
					atBoundary := parentReads == 2
					if servingOnly {
						atBoundary = parentReads == 1 && id == f.compiled.RouteArtifact.ID
					}
					if err == nil && atBoundary && !verified {
						verified = true
						_, _, _, _, verifyErr := s.store.VerifyPlatformArtifactReleaseLKG(gray.ID, model.PlatformArtifactVerifyLKGRequest{FencingToken: gray.FencingToken, AllowInitialLKG: true, Reason: "synthetic concurrent verification", Evidence: model.PlatformArtifactVerificationEvidence{ConsumerConvergence: true, LocalProbe: true, PlatformEvidence: true, WatchWindow: true, BaselineMonotonic: true, DatabaseRollbackCompatible: true, EvidenceRefs: []string{"synthetic"}}}, platformProducerPrincipal())
						testkit.Require(t, verifyErr == nil, verifyErr)
					}
					return a, err
				}
			}
			items, stage, err := s.readCheckedConsumerAssignments(context.Background(), claims, servingOnly, time.Now(), factory)
			testkit.Require(t, !(err != nil || stage != "" || sessions != 2 || !verified || len(items) == 0), "stable verified reread did not recover", len(items), stage, err, sessions, verified)
			current, err := s.store.GetPlatformArtifactRelease(gray.ID)
			testkit.Require(t, !(err != nil || current.VerificationState != "verified"), current, err)
			grayItems := 0
			for _, item := range items {
				if item.Release.ID == gray.ID {
					grayItems++
					testkit.Require(t, reflect.DeepEqual(item.Release, current), "returned pre-verification envelope")
				}
			}
			testkit.Require(t, grayItems == 2, "lost authorized artifact kinds", grayItems)
			counts := assignmentReadStageCounts(t, s)
			testkit.Require(t, !(counts["consumer-assignment-retry"] != 1 || counts["consumer-assignment-retry-ok"] != 1 || counts["consumer-assignment-retry-exhausted"] != 0), counts)
			failures := s.captures.Snapshot().ConsumerFailures.Receipts
			testkit.Require(t, !(len(failures) != 1 || failures[0].InputRead == nil || failures[0].InputRead.Stage != "assignment_changed"), "recovered original attempt evidence was lost", failures)
		})
	}
}

func TestConsumerAssignmentReadDoesNotRetryOtherFailures(t *testing.T) {
	for _, failure := range []string{"cold", "database", "conflict", "canceled"} {
		t.Run(failure, func(t *testing.T) {
			s, _, _, _ := retainedTrafficAPIFixture(t)
			claims := platformcontrol.PlatformComponentIdentityClaims{Component: model.PlatformConsumerComponentEdgeWorker, NodeID: "edge-a", ScopeKey: "global", ArtifactKinds: []string{model.PlatformArtifactKindEdgeRouteBundle}}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if failure == "canceled" {
				cancel()
			}
			sessions := 0
			factory := func() func(string) (model.PlatformArtifact, error) {
				sessions++
				return func(string) (model.PlatformArtifact, error) {
					err := store.ErrNotFound
					switch failure {
					case "database":
						err = errors.New("synthetic database read failure")
					case "conflict":
						err = store.ErrConflict
					}
					return model.PlatformArtifact{}, err
				}
			}
			items, _, err := s.readCheckedConsumerAssignments(ctx, claims, false, time.Now(), factory)
			testkit.Require(t, !(err == nil || len(items) != 0 || sessions != 1), "unrelated failure retried or disclosed assignments", len(items), err, sessions)
			for name, count := range assignmentReadStageCounts(t, s) {
				testkit.Require(t, !((name == "consumer-assignment-retry" || name == "consumer-assignment-retry-ok" || name == "consumer-assignment-retry-empty" || name == "consumer-assignment-retry-exhausted") && count != 0), "unrelated failure counted as assignment change", name, count)
			}
		})
	}
}

func TestConsumerAssignmentReadsAllAuthorizedKindsAcrossChannels(t *testing.T) {
	s, _, _, _ := retainedTrafficAPIFixture(t)
	claims := platformcontrol.PlatformComponentIdentityClaims{
		Component: model.PlatformConsumerComponentEdgeWorker, NodeID: "edge-a", ScopeKey: "global",
		ArtifactKinds: []string{model.PlatformArtifactKindEdgeRouteBundle, model.PlatformArtifactKindEdgeRankingPolicy, model.PlatformArtifactKindTrafficSafetyPolicy},
	}
	items, stage, err := s.readCheckedConsumerAssignments(t.Context(), claims, false, time.Now(), s.store.NewPlatformArtifactReadOnlySession)
	if err != nil {
		t.Fatalf("failed at %s: %v", stage, err)
	}
	channels := map[string]bool{}
	for _, item := range items {
		a := item.Assignment
		if a.ScopeKey != claims.ScopeKey || a.ExpectedConsumerSetID == "" || a.FencingToken <= 0 || channels[a.ReleaseChannel] {
			t.Fatalf("unexpected assignment: %+v", a)
		}
		channels[a.ReleaseChannel] = true
	}
	for _, channel := range []string{model.PlatformArtifactReleaseChannelShadow, model.PlatformArtifactReleaseChannelGray, model.PlatformArtifactReleaseChannelFull} {
		if !channels[channel] {
			t.Errorf("missing channel %s in %v", channel, channels)
		}
	}
}
