package main

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"fugue/internal/declarativerelease"
	"fugue/internal/releaseguardian"
)

type deploymentRecoveryObserver struct {
	declarativerelease.Cluster
	observation declarativerelease.Observation
	ownership   error
}

type deploymentRetirementObserver struct {
	deploymentRecoveryObserver
	retirement error
}

func (o deploymentRetirementObserver) VerifyCommittedEnvironmentRetirement(context.Context, declarativerelease.PlanRelease, declarativerelease.Observation, []byte, []byte) error {
	return o.retirement
}

func (o deploymentRecoveryObserver) Observe(context.Context, declarativerelease.PlanRelease, declarativerelease.TargetIdentity, []byte) (declarativerelease.Observation, error) {
	return o.observation, nil
}

func (o deploymentRecoveryObserver) VerifyOwnershipConverged(context.Context, declarativerelease.PlanRelease, []byte) error {
	return o.ownership
}

func TestVerifyCommittedDeploymentRequiresExactSuccessorAndFreshOwnership(t *testing.T) {
	files, terminal, release := monitorBundleFixture(t)
	plan, err := declarativerelease.DecodePlan(bytes.NewReader(files["release-plan.json"]))
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := declarativerelease.DecodeRecordedExecutionPlan(bytes.NewReader(files["execution-plan.json"]), plan, files["forward.json"], files["lkg.json"])
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"exact", "reviewed retirement", "retirement without proof", "retirement rejected", "third generation", "recreated", "other generation", "partial", "ownership drift", "resource drift", "prepared resource replaced"} {
		t.Run(name, func(t *testing.T) {
			final := terminal.Final
			final.Generation, final.ObservedGeneration = prepared.Prewrite.Generation+1, prepared.Prewrite.Generation+1
			final.Resources = append([]declarativerelease.ResourceObservation(nil), final.Resources...)
			final.Resources[0].Generation = final.Generation
			observer := deploymentRecoveryObserver{observation: final}
			var proof error
			switch name {
			case "recreated":
				final.UID = "recreated"
			case "other generation":
				final.Generation--
				final.ObservedGeneration--
			case "reviewed retirement", "retirement without proof", "retirement rejected", "third generation":
				final.Generation++
				final.ObservedGeneration++
				final.Resources[0].Generation = final.Generation
				observer.observation = final
				if name == "retirement rejected" {
					proof = errors.New("retirement proof rejected")
				}
				if name == "third generation" {
					final.Generation++
					final.ObservedGeneration++
					final.Resources[0].Generation = final.Generation
					observer.observation = final
				}
			case "partial":
				final.Ready--
			case "ownership drift":
				observer.ownership = errors.New("ownership drift")
			case "resource drift":
				observer.observation.Resources = append([]declarativerelease.ResourceObservation(nil), final.Resources...)
				observer.observation.Resources[0].UID = "recreated resource"
			case "prepared resource replaced":
				predecessor := declarativerelease.ResourceObservation{
					Identity: declarativerelease.ResourceIdentity{APIVersion: "v1", Kind: "Service", Namespace: "fugue-system", Name: "service"},
					Present:  true, UID: "original-service",
				}
				prepared.Prewrite.Resources = append(prepared.Prewrite.Resources, predecessor)
			}
			var cluster declarativerelease.Cluster = observer
			if name != "retirement without proof" {
				cluster = deploymentRetirementObserver{deploymentRecoveryObserver: observer, retirement: proof}
			}
			err := verifyCommittedDeployment(t.Context(), cluster, release, prepared, final, files["forward.json"], files["lkg.json"])
			if (err == nil) != (name == "exact" || name == "reviewed retirement") {
				t.Fatalf("unexpected successor verification result: %v", err)
			}
		})
	}
}

func TestCommittedGuardianCandidateFenceRequiresExactPublishedFailure(t *testing.T) {
	key := releaseguardian.Key{Component: "edge-worker-de", Group: "de"}
	stableDigest := "sha256:" + strings.Repeat("1", 64)
	candidate, err := releaseguardian.NewReleaseRecord(key, strings.Repeat("2", 40), "sha256:"+strings.Repeat("3", 64),
		"sha256:"+strings.Repeat("4", 64), stableDigest, "sha256:"+strings.Repeat("5", 64))
	if err != nil {
		t.Fatal(err)
	}
	snapshot := releaseguardian.Snapshot{
		Key: key, Record: candidate, Managed: true, CurrentRecordDigest: stableDigest, LastSuccessfulLKG: stableDigest,
		Desired: releaseguardian.DesiredRelease{APIVersion: releaseguardian.APIVersion, Kind: releaseguardian.DesiredReleaseKind,
			Component: key.Component, Group: key.Group, RecordDigest: candidate.RecordDigest, Generation: 9},
		PreviousStatus: &releaseguardian.ReleaseStatus{APIVersion: releaseguardian.APIVersion, Kind: releaseguardian.ReleaseStatusKind,
			Component: key.Component, Group: key.Group, State: releaseguardian.StateRecoveryRequired,
			CurrentRecordDigest: stableDigest, TargetRecordDigest: candidate.RecordDigest, LastSuccessfulLKG: stableDigest,
			Reason: "lkg-unproven: committed authority receipt was lost", RolloutReceiptDigest: "sha256:" + strings.Repeat("6", 64)},
	}
	if !committedGuardianCandidateFenced(snapshot, key, candidate) {
		t.Fatal("exact committed Guardian failure was rejected")
	}

	for name, mutate := range map[string]func(*releaseguardian.Snapshot, *releaseguardian.ReleaseRecord){
		"unmanaged": func(value *releaseguardian.Snapshot, _ *releaseguardian.ReleaseRecord) { value.Managed = false },
		"desired drift": func(value *releaseguardian.Snapshot, _ *releaseguardian.ReleaseRecord) {
			value.Desired.RecordDigest = stableDigest
		},
		"current drift": func(value *releaseguardian.Snapshot, _ *releaseguardian.ReleaseRecord) {
			value.CurrentRecordDigest = "sha256:" + strings.Repeat("7", 64)
		},
		"candidate drift": func(_ *releaseguardian.Snapshot, value *releaseguardian.ReleaseRecord) {
			value.ConfigSHA = strings.Repeat("8", 40)
		},
		"target drift": func(value *releaseguardian.Snapshot, _ *releaseguardian.ReleaseRecord) {
			value.PreviousStatus.TargetRecordDigest = stableDigest
		},
		"missing receipt": func(value *releaseguardian.Snapshot, _ *releaseguardian.ReleaseRecord) {
			value.PreviousStatus.RolloutReceiptDigest = ""
		},
		"rollback receipt": func(value *releaseguardian.Snapshot, _ *releaseguardian.ReleaseRecord) {
			value.PreviousStatus.RollbackReceiptDigest = "sha256:" + strings.Repeat("9", 64)
		},
		"wrong reason": func(value *releaseguardian.Snapshot, _ *releaseguardian.ReleaseRecord) {
			value.PreviousStatus.Reason = "ordinary failure"
		},
		"wrong state": func(value *releaseguardian.Snapshot, _ *releaseguardian.ReleaseRecord) {
			value.PreviousStatus.State = releaseguardian.StateDegraded
		},
	} {
		t.Run(name, func(t *testing.T) {
			value, record := snapshot, candidate
			status := *snapshot.PreviousStatus
			value.PreviousStatus = &status
			mutate(&value, &record)
			if committedGuardianCandidateFenced(value, key, record) {
				t.Fatal("drifted committed Guardian failure was accepted")
			}
		})
	}
}
