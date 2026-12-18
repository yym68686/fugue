package declarativerelease

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"fugue/internal/testkit"
	"strings"
	"testing"
	"time"
)

type fakeCluster struct {
	observations         []Observation
	observationErrors    []error
	observedManifests    [][]byte
	cas                  []Observation
	casManifests         [][]byte
	degraded             []Observation
	verifiedTargets      []TargetIdentity
	verifyErrors         []error
	dryRuns              int
	applies              int
	appliedManifests     [][]byte
	applyErrors          []error
	deleteCreated        int
	health               []Observation
	healthErrors         []error
	healthTargets        []TargetIdentity
	healthPrewrite       []bool
	healthPreservedRoute []bool
	converged            [][]byte
	convergedErrors      []error
	monitorConverged     [][]byte
	monitorErrors        []error
	rollbackDriftChecks  int
	rollbackDriftErrors  []error
}

type committedFakeCluster struct {
	*fakeCluster
	committed      Observation
	committedError error
	committedCalls int
}

func (fake *committedFakeCluster) ReconcileCommittedForward(context.Context, PlanRelease, TargetIdentity, []byte) (Observation, error) {
	fake.committedCalls++
	return fake.committed, fake.committedError
}

func (fake *fakeCluster) Observe(_ context.Context, _ PlanRelease, _ TargetIdentity, manifest []byte) (Observation, error) {
	fake.observedManifests = append(fake.observedManifests, append([]byte(nil), manifest...))
	if len(fake.observationErrors) > 0 {
		err := fake.observationErrors[0]
		fake.observationErrors = fake.observationErrors[1:]
		if err != nil {
			return Observation{}, err
		}
	}
	if len(fake.observations) == 0 {
		return Observation{}, errors.New("no observation")
	}
	value := fake.observations[0]
	fake.observations = fake.observations[1:]
	return value, nil
}

func (fake *fakeCluster) ObserveCAS(ctx context.Context, release PlanRelease, manifest []byte) (Observation, error) {
	fake.casManifests = append(fake.casManifests, append([]byte(nil), manifest...))
	if len(fake.cas) == 0 {
		return fake.Observe(ctx, release, TargetIdentity{}, manifest)
	}
	value := fake.cas[0]
	fake.cas = fake.cas[1:]
	return value, nil
}

func (fake *fakeCluster) ObserveDegraded(context.Context, PlanRelease, []byte) (Observation, error) {
	if len(fake.degraded) == 0 {
		return Observation{}, errors.New("no degraded observation")
	}
	value := fake.degraded[0]
	fake.degraded = fake.degraded[1:]
	return value, nil
}

func (fake *fakeCluster) VerifyTarget(_ context.Context, target TargetIdentity) error {
	fake.verifiedTargets = append(fake.verifiedTargets, target)
	if len(fake.verifyErrors) == 0 {
		return nil
	}
	err := fake.verifyErrors[0]
	fake.verifyErrors = fake.verifyErrors[1:]
	return err
}

func (fake *fakeCluster) DryRunApply(context.Context, PlanRelease, []byte) error {
	fake.dryRuns++
	return nil
}

func (fake *fakeCluster) Apply(_ context.Context, _ PlanRelease, _ TargetIdentity, manifest []byte) error {
	fake.applies++
	fake.appliedManifests = append(fake.appliedManifests, manifest)
	if len(fake.applyErrors) == 0 {
		return nil
	}
	err := fake.applyErrors[0]
	fake.applyErrors = fake.applyErrors[1:]
	return err
}

func (fake *fakeCluster) Delete(context.Context, PlanRelease, []byte, Observation) error {
	fake.applies++
	return nil
}

func (fake *fakeCluster) DeleteCreated(context.Context, PlanRelease, []byte, Observation, Observation) error {
	fake.deleteCreated++
	return nil
}

func (fake *fakeCluster) DeleteCreatedForOwnershipTakeover(context.Context, PlanRelease, []byte, []byte, Observation, Observation) error {
	fake.deleteCreated++
	return nil
}

func (fake *fakeCluster) ClearOwnershipTakeoverForwardOnlyFields(context.Context, PlanRelease, []byte, []byte, Observation) error {
	return nil
}

func (fake *fakeCluster) WaitHealthy(ctx context.Context, _ PlanRelease, target TargetIdentity, _ []byte) (Observation, error) {
	fake.healthTargets = append(fake.healthTargets, target)
	fake.healthPrewrite = append(fake.healthPrewrite, IsPrewritePredecessorHealthWait(ctx))
	fake.healthPreservedRoute = append(fake.healthPreservedRoute, IsPreservedRouteHealthWait(ctx))
	var value Observation
	if len(fake.health) > 0 {
		value = fake.health[0]
		fake.health = fake.health[1:]
	}
	if len(fake.healthErrors) == 0 {
		return value, nil
	}
	err := fake.healthErrors[0]
	fake.healthErrors = fake.healthErrors[1:]
	return value, err
}

func (fake *fakeCluster) Converged(_ context.Context, _ PlanRelease, manifest []byte) error {
	fake.converged = append(fake.converged, append([]byte(nil), manifest...))
	if len(fake.convergedErrors) > 0 {
		err := fake.convergedErrors[0]
		fake.convergedErrors = fake.convergedErrors[1:]
		return err
	}
	return nil
}

func (fake *fakeCluster) MonitorConverged(_ context.Context, _ PlanRelease, manifest []byte) error {
	fake.monitorConverged = append(fake.monitorConverged, append([]byte(nil), manifest...))
	if len(fake.monitorErrors) > 0 {
		err := fake.monitorErrors[0]
		fake.monitorErrors = fake.monitorErrors[1:]
		return err
	}
	return nil
}

func (fake *fakeCluster) VerifyOwnershipConverged(context.Context, PlanRelease, []byte) error {
	return nil
}

func (fake *fakeCluster) ValidateEmergencyRollbackDrift(_ context.Context, _ PlanRelease, _ []byte, current Observation) (Observation, error) {
	fake.rollbackDriftChecks++
	if len(fake.rollbackDriftErrors) == 0 {
		return current, nil
	}
	err := fake.rollbackDriftErrors[0]
	fake.rollbackDriftErrors = fake.rollbackDriftErrors[1:]
	return Observation{}, err
}

func executionFixture(t *testing.T) (Plan, ArtifactReceipt, RenderedManifests, Observation, Observation) {
	t.Helper()
	return executionFixtureForPlan(t, boundAPIPlan(t))
}

func retryExecutionFixture(t *testing.T) (Plan, ArtifactReceipt, RenderedManifests, Observation, Observation) {
	t.Helper()
	plan := boundAPIPlan(t)
	plan.PlanDigest = ""
	plan.Releases[0].IntentGeneration = 2
	plan.Releases[0].RetrySameLKG = true
	unsigned := testkit.Must(CanonicalJSON(plan))(t)
	plan.PlanDigest = digestOf(unsigned)
	return executionFixtureForPlan(t, plan)
}

func executionFixtureForPlan(t *testing.T, plan Plan) (Plan, ArtifactReceipt, RenderedManifests, Observation, Observation) {
	t.Helper()
	verification := RegistryVerification{Image: "ghcr.io/example/fugue-api@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", IndexDigest: "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", ManifestDigest: "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", ConfigDigest: "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd", OCIRevision: testSHA2, Platform: "linux/amd64", Verification: "registry_manifest_config_and_layer_get", BlobCount: 2, LayerProbeCount: 1, RequestCount: 5, TotalLayerBytes: 100}
	receipt := testkit.Must(MaterializeArtifactReceipt(plan, "api", verification))(t)
	base := []byte(`{"apiVersion":"release.fugue.dev/v2","items":[{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"fugue-fugue-api","namespace":"fugue-system"},"spec":{"replicas":2,"strategy":{"type":"RollingUpdate"},"template":{"metadata":{},"spec":{"containers":[{"image":"ghcr.io/example/fugue-api:old","name":"api"}]}}}}],"kind":"ComponentResourceSet"}`)
	rendered := testkit.Must(RenderManifests(plan, "api", receipt, bytesReader(base), bytesReader(base)))(t)
	lkg := stableObservation("1", "10", "ghcr.io/example/fugue-api@"+testDigest, testSHA1)
	forward := stableObservation("1", "11", receipt.ImmutableRef, testSHA2)
	return plan, receipt, rendered, lkg, forward
}

func casOnlyObservation(observation Observation) Observation {
	return Observation{Present: observation.Present, Primary: observation.Primary, UID: observation.UID, ResourceVersion: observation.ResourceVersion, Generation: observation.Generation, Resources: append([]ResourceObservation(nil), observation.Resources...)}
}

func stableObservation(uid, rv, image, revision string) Observation {
	return Observation{
		Present: true,
		Primary: ResourceIdentity{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "fugue-system", Name: "fugue-fugue-api"},
		UID:     uid, ResourceVersion: rv, Generation: 5, ObservedGeneration: 5,
		Desired: 2, Updated: 2, Ready: 2, Available: 2,
		ImageRef: image, ImageID: "sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
		ConfigSHA: revision, ManifestSHA: revision, OCIRevision: revision,
		TemplateDigest: "sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
		HealthDigest:   "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		FieldManagers:  []string{"fugue-api-declarative"},
		Resources:      []ResourceObservation{{Identity: ResourceIdentity{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "fugue-system", Name: "fugue-fugue-api"}, Present: true, UID: uid, ResourceVersion: rv, Generation: 5, ObjectDigest: "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", FieldManagers: []string{"fugue-api-declarative"}}},
	}
}

func TestExecuteVerifiesForwardAndReconcilesCommitUnknown(t *testing.T) {
	plan, receipt, rendered, lkg, forward := executionFixture(t)
	fake := &fakeCluster{observations: []Observation{lkg, lkg}, health: []Observation{lkg}}
	prepared, err := PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0))
	testkit.Requiref(t, !(err != nil || fake.dryRuns != 2), "prepare: %v dryRuns=%d", err, fake.dryRuns)
	fake.observations = []Observation{lkg}
	fake.applyErrors = []error{errors.New("transport closed")}
	fake.health = []Observation{forward}
	result := Execute(context.Background(), fake, plan, prepared, rendered.Forward, rendered.LKG)
	testkit.Requiref(t, !(result.Status != "verified" || result.Reason != "forward-commit-unknown-reconciled" || result.ForwardApplyCount != 1 || result.LKGApplyCount != 0 || fake.applies != 1), "unexpected execution result: %+v applies=%d", result, fake.applies)
}

func TestExecuteRetainsApplyFailureWhenNoProductionWriteOccurred(t *testing.T) {
	plan, receipt, rendered, lkg, _ := executionFixture(t)
	fake := &fakeCluster{observations: []Observation{lkg, lkg}, health: []Observation{lkg}}
	prepared := testkit.Must(PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0)))(t)
	fake.observations = []Observation{lkg, lkg}
	fake.applyErrors = []error{errors.New("stage edge Worker candidate: HTTP 409 (sequence_conflict)")}
	fake.health = []Observation{lkg}
	fake.healthErrors = []error{errors.New("forward health was not reached")}
	result := Execute(context.Background(), fake, plan, prepared, rendered.Forward, rendered.LKG)
	testkit.Requiref(t, !(result.Status != "failed-no-write" || result.Reason != "forward-apply-rejected-before-commit" || result.FailureClass != "forward_apply" || result.FailureDetail != "stage edge Worker candidate: HTTP 409 (sequence_conflict)" || result.ForwardApplyCount != 1 || result.LKGApplyCount != 0 || fake.applies != 1), "no-write apply failure lost its cause: result=%+v applies=%d", result, fake.applies)
}

func TestFailedEdgeGroupTransitionSkipsMixedIdentityHealthCheck(t *testing.T) {
	applyErr := errors.New("wait Guardian authority switch: transition timed out")
	partial := stableObservation("1", "11", "ghcr.io/example/fugue-edge@"+testDigest, testSHA1)
	release := PlanRelease{Transition: &Transition{Type: "edge-group-ab", EdgeGroupAB: &EdgeGroupABTransition{}}}
	fake := &fakeCluster{cas: []Observation{partial}, healthErrors: []error{errors.New("false live image provenance mismatch")}}
	observed, healthErr, convergedErr := observeForwardResult(context.Background(), fake, release, TargetIdentity{Present: true, ImageRef: "ghcr.io/example/fugue-edge@sha256:" + strings.Repeat("b", 64), ConfigSHA: testSHA2}, []byte(`{"kind":"ComponentResourceSet"}`), applyErr)
	testkit.Requiref(t, !(!errors.Is(healthErr, applyErr) || convergedErr != nil || observed.ResourceVersion != partial.ResourceVersion), "transition failure was not preserved: observed=%+v health=%v converged=%v", observed, healthErr, convergedErr)
	testkit.Requiref(t, !(len(fake.healthTargets) != 0 || len(fake.converged) != 0), "mixed edge transition ran generic target checks: health=%d converged=%d", len(fake.healthTargets), len(fake.converged))
	testkit.Equal(t, forwardFailureDetail(applyErr, errors.New("secondary health error"), errors.New("secondary convergence error")), applyErr.Error())
	testkit.Equal(t, forwardFailureClass(applyErr, healthErr, convergedErr, observed, TargetIdentity{}, release), "forward_apply", "transition apply failure was misclassified")
}

func TestSuccessfulEdgeGroupTransitionUsesCommittedAuthorityReconciler(t *testing.T) {
	target := TargetIdentity{Present: true, ImageRef: "ghcr.io/example/fugue-edge@sha256:" + strings.Repeat("b", 64), ConfigSHA: testSHA2, ManifestSHA: testSHA2, OCIRevision: testSHA2}
	committed := stableObservation("front", "12", target.ImageRef, target.ConfigSHA)
	committed.ManifestSHA, committed.OCIRevision = target.ManifestSHA, target.OCIRevision
	fake := &committedFakeCluster{fakeCluster: &fakeCluster{}, committed: committed}
	release := PlanRelease{Transition: &Transition{Type: "edge-group-ab", EdgeGroupAB: &EdgeGroupABTransition{}}}
	observed, healthErr, convergedErr := observeForwardResult(context.Background(), fake, release, target, []byte(`{"kind":"ComponentResourceSet"}`), nil)
	testkit.Requiref(t, !(healthErr != nil || convergedErr != nil || fake.committedCalls != 1 || !observed.SameSpecIdentity(committed)), "committed edge result=%+v health=%v converged=%v calls=%d", observed, healthErr, convergedErr, fake.committedCalls)
	testkit.Requiref(t, !(len(fake.healthTargets) != 0 || len(fake.converged) != 0), "successful edge transition ran generic target checks: health=%d converged=%d", len(fake.healthTargets), len(fake.converged))
	fake.committedError = errors.New("authority drift")
	_, healthErr, convergedErr = observeForwardResult(context.Background(), fake, release, target, []byte(`{"kind":"ComponentResourceSet"}`), nil)
	testkit.Requiref(t, !(!errors.Is(healthErr, fake.committedError) || convergedErr != nil), "unproven committed edge transition was accepted: health=%v converged=%v", healthErr, convergedErr)
}

func TestReconcileExecutionUsesCommittedAuthorityForEdgeGroup(t *testing.T) {
	forwardManifest := []byte(`{"apiVersion":"release.fugue.dev/v2","items":[{"apiVersion":"apps/v1","kind":"DaemonSet","metadata":{"name":"edge-front","namespace":"fugue-system"}}],"kind":"ComponentResourceSet"}`)
	lkgManifest := append([]byte(nil), forwardManifest...)
	release := PlanRelease{
		ComponentID: "edge-worker-us", IntentDigest: "sha256:" + strings.Repeat("3", 64), IntentGeneration: 2,
		ExpectedPreviousPresent: true, ExpectedPreviousConfigSHA: testSHA1, ExpectedPreviousManifestSHA: testSHA1,
		ExpectedPreviousOCIRevision: testSHA1, ExpectedPreviousImageDigest: testDigest,
		SupersedesFailedConfigSHA: strings.Repeat("f", 40), Artifact: Artifact{Repository: "ghcr.io/example/fugue-edge"},
		Workload:        Workload{APIVersion: "apps/v1", Kind: "DaemonSet", Namespace: "fugue-system", Name: "edge-front", Container: "edge-front", FieldManager: "fugue-api-declarative", RolloutMode: "on-delete"},
		ArtifactTargets: []ArtifactTarget{{APIVersion: "apps/v1", Kind: "DaemonSet", Namespace: "fugue-system", Name: "edge-front", Container: "edge-front", ContainerType: "container"}, {APIVersion: "apps/v1", Kind: "DaemonSet", Namespace: "fugue-system", Name: "edge-worker-a", Container: "edge", ContainerType: "container"}, {APIVersion: "apps/v1", Kind: "DaemonSet", Namespace: "fugue-system", Name: "edge-worker-b", Container: "edge", ContainerType: "container"}},
		Transition:      &Transition{Type: "edge-group-ab", EdgeGroupAB: &EdgeGroupABTransition{GroupID: "edge-group-country-us", FrontName: "edge-front", WorkerAName: "edge-worker-a", WorkerBName: "edge-worker-b", WorkerContainer: "edge", ActivationStatePath: "/var/lib/fugue-edge-front/activation.json", CASBinary: "/usr/local/bin/fugue-edge-front-cas", ExpectedNodes: 1, SoakSeconds: 180}},
		Health:          []HealthProbe{{Type: "daemonset", Name: "edge-front"}}, Concurrency: "fugue-production-edge-worker-us",
	}
	plan := Plan{APIVersion: IntentAPIVersion, Kind: "ProductionReleasePlan", BaseSHA: testSHA1, HeadSHA: testSHA2, Releases: []PlanRelease{release}}
	planRaw, _ := CanonicalJSON(plan)
	plan.PlanDigest = digestOf(planRaw)
	forwardTarget := TargetIdentity{Present: true, ImageRef: "ghcr.io/example/fugue-edge@sha256:" + strings.Repeat("b", 64), ConfigSHA: testSHA2, ManifestSHA: testSHA2, OCIRevision: testSHA2, ManifestDigest: digestOf(forwardManifest)}
	lkgTarget := TargetIdentity{Present: true, ImageRef: "ghcr.io/example/fugue-edge@" + testDigest, ConfigSHA: testSHA1, ManifestSHA: testSHA1, OCIRevision: testSHA1, ManifestDigest: digestOf(lkgManifest)}
	final := stableObservation("front-uid", "42", forwardTarget.ImageRef, testSHA2)
	final.Primary = ResourceIdentity{APIVersion: "apps/v1", Kind: "DaemonSet", Namespace: "fugue-system", Name: "edge-front"}
	final.Resources[0].Identity = final.Primary
	final.Desired, final.Updated, final.Ready, final.Available = 1, 1, 1, 1
	prewrite := stableObservation("front-uid", "41", lkgTarget.ImageRef, testSHA1)
	prewrite.Primary = final.Primary
	prewrite.Resources[0].Identity = final.Primary
	prewrite.Desired, prewrite.Updated, prewrite.Ready, prewrite.Available = 1, 1, 1, 1
	prepared := ExecutionPlan{APIVersion: ExecutionPlanAPIVersion, Kind: ExecutionPlanKind, Component: release.ComponentID, ConfigSHA: testSHA2, ReleasePlanDigest: plan.PlanDigest, IntentDigest: release.IntentDigest, ArtifactDigest: "sha256:" + strings.Repeat("4", 64), Forward: forwardTarget, LKG: lkgTarget, Prewrite: prewrite, PreparedAt: time.Unix(1, 0).UTC().Format(time.RFC3339Nano)}
	preparedRaw, _ := CanonicalJSON(prepared)
	prepared.PlanDigest = digestOf(preparedRaw)
	mustNoErr(t, prepared.Validate(plan, forwardManifest, lkgManifest))
	fake := &committedFakeCluster{fakeCluster: &fakeCluster{}, committed: final}
	result := ReconcileExecution(context.Background(), fake, plan, prepared, forwardManifest, lkgManifest)
	testkit.Requiref(t, !(result.Status != "verified" || result.Reason != "committed-authority-reconciled-after-executor-failure" || fake.committedCalls != 1 || fake.applies != 0), "result=%+v committedCalls=%d applies=%d", result, fake.committedCalls, fake.applies)
	fake.committedError = errors.New("authority drift")
	result = ReconcileExecution(context.Background(), fake, plan, prepared, forwardManifest, lkgManifest)
	testkit.Requiref(t, !(result.Status != "recovery-required" || result.Reason != "committed-forward-reconcile-unproven" || result.FailureDetail != "authority drift"), "unproven authority was accepted: %+v", result)
	t.Run("inactive slot is still draining after other members progressed", func(t *testing.T) {
		waiting := &fakeCluster{observations: []Observation{prewrite, final}, applyErrors: []error{ErrInactiveWorkerDraining}}
		got := Execute(t.Context(), waiting, plan, prepared, forwardManifest, lkgManifest)
		testkit.Requiref(t, !(got.Status != "recovery-required" || got.Reason != "inactive-worker-drain-pending" || got.Final.UID != final.UID || got.ForwardApplyCount != 1 || got.LKGApplyCount != 0 || waiting.applies != 1), "draining was mistaken for completion or rollback: %+v", got)
	})
}

func TestControlledEdgeRecoveryBindsCASWithoutGenericManifestConvergence(t *testing.T) {
	lkg := stableObservation("1", "10", "ghcr.io/example/fugue-api@"+testDigest, testSHA1)
	degraded := casOnlyObservation(lkg)
	release := PlanRelease{ExpectedPreviousPresent: true, ExpectedPreviousConfigSHA: testSHA1, SupersedesFailedConfigSHA: strings.Repeat("f", 40), Artifact: Artifact{Repository: "ghcr.io/example/fugue-api"}, Transition: &Transition{Type: "edge-group-ab", EdgeGroupAB: &EdgeGroupABTransition{}}}
	fake := &fakeCluster{cas: []Observation{degraded, degraded}}
	prepared, err := prepareControlledEdgeRecoveryPredecessor(context.Background(), fake, release, TargetIdentity{Present: true, ImageRef: lkg.ImageRef, ConfigSHA: testSHA1, ManifestSHA: testSHA1, OCIRevision: testSHA1}, []byte(`{"kind":"ComponentResourceSet"}`))
	testkit.Requiref(t, !(err != nil || !prepared.SameSpecIdentity(degraded) || len(fake.verifiedTargets) != 1 || len(fake.casManifests) != 2 || len(fake.converged) != 0), "controlled edge recovery used invalid predecessor evidence: prepared=%+v verified=%d cas=%d converged=%d err=%v", prepared, len(fake.verifiedTargets), len(fake.casManifests), len(fake.converged), err)
}

func TestPrepareObservesTheLivePredecessorAgainstTheLKGManifest(t *testing.T) {
	plan, receipt, rendered, lkg, _ := executionFixture(t)
	fake := &fakeCluster{observations: []Observation{lkg, lkg}, health: []Observation{lkg}}
	testkit.NoErr(t, testkit.Err(PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0))))
	testkit.Requiref(t, len(fake.observedManifests) == 2, "observations=%d want=2", len(fake.observedManifests))
	for index, manifest := range fake.observedManifests {
		testkit.Requiref(t, bytes.Equal(manifest, rendered.LKG), "observation %d used the forward manifest to validate the live predecessor", index)
	}
}

func TestPrepareBindsAbsentForwardOnlyResourceWithoutWeakeningPredecessorCAS(t *testing.T) {
	plan, receipt, rendered, lkg, _ := executionFixture(t)
	forwardSet, err := DecodeResourceSet(bytes.NewReader(rendered.Forward))
	mustNoErr(t, err)
	forwardSet.Items = append(forwardSet.Items, map[string]any{"apiVersion": "v1", "kind": "Service", "metadata": map[string]any{"name": "fugue-api-extra", "namespace": "fugue-system"}, "spec": map[string]any{"ports": []any{map[string]any{"port": json.Number("443")}}, "selector": map[string]any{"app": "api"}}})
	rendered.Forward, err = CanonicalJSON(forwardSet)
	mustNoErr(t, err)
	rendered.ForwardDigest = digestOf(rendered.Forward)
	forwardCAS := casOnlyObservation(lkg)
	forwardCAS.ResourceVersion = "11"
	forwardCAS.Resources[0].ResourceVersion = "11"
	forwardCAS.Resources = append(forwardCAS.Resources, ResourceObservation{Identity: ResourceIdentity{APIVersion: "v1", Kind: "Service", Namespace: "fugue-system", Name: "fugue-api-extra"}})
	fake := &fakeCluster{observations: []Observation{lkg, lkg}, health: []Observation{lkg}, cas: []Observation{forwardCAS}}
	prepared, err := PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0))
	testkit.Requiref(t, !(err != nil || fake.dryRuns != 2 || prepared.Prewrite.ResourceVersion != "11" || len(prepared.Prewrite.Resources) != 2 || prepared.Prewrite.Resources[1].Present), "forward-only absent CAS was not bound: plan=%+v dryRuns=%d err=%v", prepared, fake.dryRuns, err)
}

func TestPrepareRejectsExistingOrDriftedForwardOnlyResourceCAS(t *testing.T) {
	plan, receipt, rendered, lkg, _ := executionFixture(t)
	forwardSet, err := DecodeResourceSet(bytes.NewReader(rendered.Forward))
	mustNoErr(t, err)
	extraIdentity := ResourceIdentity{APIVersion: "v1", Kind: "Service", Namespace: "fugue-system", Name: "fugue-api-extra"}
	forwardSet.Items = append(forwardSet.Items, map[string]any{"apiVersion": "v1", "kind": "Service", "metadata": map[string]any{"name": extraIdentity.Name, "namespace": extraIdentity.Namespace}, "spec": map[string]any{"ports": []any{map[string]any{"port": json.Number("443")}}}})
	rendered.Forward, err = CanonicalJSON(forwardSet)
	mustNoErr(t, err)
	rendered.ForwardDigest = digestOf(rendered.Forward)
	for name, mutate := range map[string]func(*Observation){
		"existing": func(observation *Observation) {
			observation.Resources = append(observation.Resources, ResourceObservation{Identity: extraIdentity, Present: true, UID: "foreign-uid", ResourceVersion: "7", ObjectDigest: testDigest, FieldManagers: []string{"foreign-manager"}})
		},
		"predecessor-drift": func(observation *Observation) {
			observation.Resources[0].ObjectDigest = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
			observation.Resources = append(observation.Resources, ResourceObservation{Identity: extraIdentity})
		},
	} {
		t.Run(name, func(t *testing.T) {
			fresh := casOnlyObservation(lkg)
			mutate(&fresh)
			fake := &fakeCluster{observations: []Observation{lkg, lkg}, health: []Observation{lkg}, cas: []Observation{fresh}}
			if _, err := PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0)); err == nil || fake.dryRuns != 0 {
				t.Fatalf("unsafe forward-only CAS was accepted: dryRuns=%d err=%v", fake.dryRuns, err)
			}
		})
	}
}

func TestPrepareRejectsAnLKGRestartDuringPrewriteValidation(t *testing.T) {
	plan, receipt, rendered, lkg, _ := executionFixture(t)
	changed := lkg
	changed.HealthDigest = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	fake := &fakeCluster{observations: []Observation{lkg, changed}, health: []Observation{lkg}}
	testkit.ErrContains(t, testkit.Err(PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0))), "health changed", "changing LKG health witness was accepted")
}

func TestPrepareComparesPodHealthUsingTheSameObservationSemantics(t *testing.T) {
	plan, receipt, rendered, lkg, _ := executionFixture(t)
	probeAugmented := lkg
	probeAugmented.HealthDigest = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	fake := &fakeCluster{observations: []Observation{lkg, lkg}, health: []Observation{probeAugmented}}
	testkit.NoErr(t, testkit.Err(PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0))), "probe-augmented health witness was compared with the pod-only witness")
}

func TestPrepareRecoversTheDeclaredLKGAfterATransientUnreadyObservation(t *testing.T) {
	plan, receipt, rendered, lkg, _ := executionFixture(t)
	fake := &fakeCluster{observationErrors: []error{errors.New("ready workload pod count mismatch")}, observations: []Observation{lkg, lkg}, health: []Observation{lkg}}
	prepared, err := PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0))
	testkit.Requiref(t, !(err != nil || prepared.AlreadyConverged || fake.dryRuns != 2), "transiently unready LKG did not recover: plan=%+v dryRuns=%d err=%v", prepared, fake.dryRuns, err)
	testkit.Requiref(t, !(len(fake.healthTargets) != 1 || fake.healthTargets[0].OCIRevision != plan.Releases[0].ExpectedPreviousOCIRevision), "prepare waited on the forward target before the declared LKG: %+v", fake.healthTargets)
}

func TestPrepareFailedAtomSuccessorAdvancesFromTypedReadyCountMismatch(t *testing.T) {
	plan := boundAPIPlan(t)
	plan.PlanDigest = ""
	plan.Releases[0].SupersedesFailedConfigSHA = strings.Repeat("f", 40)
	unsigned, err := CanonicalJSON(plan)
	mustNoErr(t, err)
	plan.PlanDigest = digestOf(unsigned)
	plan, receipt, rendered, lkg, forward := executionFixtureForPlan(t, plan)
	testkit.Requiref(t, !(plan.Releases[0].RetrySameLKG || plan.Releases[0].SupersedesFailedConfigSHA == ""), "fixture is not a failed-atom successor: %+v", plan.Releases[0])
	degraded := casOnlyObservation(lkg)
	fake := &fakeCluster{observations: []Observation{lkg}, healthErrors: []error{fmt.Errorf("%w: ready workload pod count mismatch: got=0 want=1", ErrDegradedPredecessorHealth)}, cas: []Observation{degraded, degraded}}
	prepared, err := PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Now().UTC())
	testkit.Requiref(t, !(err != nil || !prepared.DegradedPredecessor || prepared.AlreadyConverged || len(fake.verifiedTargets) != 1 || len(fake.healthTargets) != 1), "independent degraded predecessor: plan=%+v verified=%d health_waits=%d err=%v", prepared, len(fake.verifiedTargets), len(fake.healthTargets), err)
	testkit.Requiref(t, !(fake.healthTargets[0] != prepared.LKG || !fake.healthPrewrite[0] || fake.verifiedTargets[0] != prepared.LKG || len(fake.casManifests) != 2 || len(fake.converged) != 1 || fake.dryRuns != 2), "independent degraded predecessor was not exact-CAS verified: health=%+v marked=%+v verified=%+v cas=%d converged=%d dryRuns=%d", fake.healthTargets, fake.healthPrewrite, fake.verifiedTargets, len(fake.casManifests), len(fake.converged), fake.dryRuns)
	encoded := testkit.Must(CanonicalJSON(prepared))(t)
	prepared = testkit.Must(DecodeExecutionPlan(bytes.NewReader(encoded), plan, rendered.Forward, rendered.LKG))(t)
	current := casOnlyObservation(lkg)
	current.ResourceVersion = "11"
	current.Resources[0].ResourceVersion = "11"
	fake.cas = []Observation{current}
	fake.health = []Observation{forward}
	result := Execute(context.Background(), fake, plan, prepared, rendered.Forward, rendered.LKG)
	testkit.Requiref(t, !(result.Status != "verified" || result.Reason != "forward-verified" || result.ForwardApplyCount != 1 || fake.applies != 1), "failed-atom degraded predecessor did not execute: result=%+v applies=%d", result, fake.applies)
}

func TestDegradedPredecessorPreservesOnlyPreexistingPublicRouteFailure(t *testing.T) {
	plan := boundAPIPlan(t)
	plan.PlanDigest = ""
	plan.Releases[0].SupersedesFailedConfigSHA = strings.Repeat("f", 40)
	plan.Releases[0].Health = append(plan.Releases[0].Health, HealthProbe{Type: "public-route-http", Name: "edge-group-country-de", Address: "192.0.2.10:443", Host: "fugue.pro", Path: "/healthz", Expected: "ok"})
	unsigned, err := CanonicalJSON(plan)
	mustNoErr(t, err)
	plan.PlanDigest = digestOf(unsigned)
	plan, receipt, rendered, lkg, forward := executionFixtureForPlan(t, plan)
	degraded := casOnlyObservation(lkg)
	fake := &fakeCluster{observations: []Observation{lkg}, healthErrors: []error{fmt.Errorf("%w: %w: public route canary response is invalid", ErrDegradedPredecessorHealth, ErrPublicRouteHealth)}, cas: []Observation{degraded, degraded}}
	prepared, err := PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Now().UTC())
	testkit.Requiref(t, !(err != nil || !prepared.DegradedPredecessor || !prepared.DegradedRoute), "prepare route-degraded predecessor: plan=%+v err=%v", prepared, err)
	encoded := testkit.Must(CanonicalJSON(prepared))(t)
	prepared = testkit.Must(DecodeExecutionPlan(bytes.NewReader(encoded), plan, rendered.Forward, rendered.LKG))(t)
	current := casOnlyObservation(lkg)
	current.ResourceVersion = "11"
	current.Resources[0].ResourceVersion = "11"
	fake.cas = []Observation{current}
	fake.health = []Observation{forward}
	fake.healthErrors = []error{fmt.Errorf("%w: public route canary response is invalid", ErrPublicRouteHealth)}
	result := Execute(context.Background(), fake, plan, prepared, rendered.Forward, rendered.LKG)
	testkit.Requiref(t, !(result.Status != "verified" || result.Reason != "forward-verified-with-preserved-route-degradation" || result.ForwardApplyCount != 1 || result.LKGApplyCount != 0 || fake.applies != 1 || len(fake.healthPreservedRoute) == 0 || !fake.healthPreservedRoute[len(fake.healthPreservedRoute)-1]), "route-degraded predecessor was not preserved exactly: result=%+v applies=%d route_waits=%v", result, fake.applies, fake.healthPreservedRoute)
}

func TestExecutionPlanRejectsUnprovenDegradedRoute(t *testing.T) {
	plan, receipt, rendered, lkg, _ := retryExecutionFixture(t)
	degraded := casOnlyObservation(lkg)
	fake := &fakeCluster{cas: []Observation{degraded, degraded}}
	prepared, err := PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Now().UTC())
	testkit.Requiref(t, !(err != nil || !prepared.DegradedPredecessor), "prepare degraded predecessor: plan=%+v err=%v", prepared, err)
	prepared.DegradedRoute = true
	prepared.PlanDigest = ""
	unsigned := testkit.Must(CanonicalJSON(prepared))(t)
	prepared.PlanDigest = digestOf(unsigned)
	testkit.ErrContains(t, prepared.Validate(plan, rendered.Forward, rendered.LKG), "degraded route recovery is not authorized", "execution plan accepted route recovery without a public route probe")
}

func TestPrepareFailedAtomSuccessorUsesTypedPredecessorWaitAfterObservationError(t *testing.T) {
	plan := boundAPIPlan(t)
	plan.PlanDigest = ""
	plan.Releases[0].SupersedesFailedConfigSHA = strings.Repeat("f", 40)
	unsigned, err := CanonicalJSON(plan)
	mustNoErr(t, err)
	plan.PlanDigest = digestOf(unsigned)
	plan, receipt, rendered, lkg, _ := executionFixtureForPlan(t, plan)
	degraded := casOnlyObservation(lkg)
	fake := &fakeCluster{observationErrors: []error{errors.New("transient predecessor observation error")}, healthErrors: []error{fmt.Errorf("%w: ready workload pod count mismatch: got=0 want=1", ErrDegradedPredecessorHealth)}, cas: []Observation{degraded, degraded}}
	prepared, err := PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Now().UTC())
	testkit.Requiref(t, !(err != nil || !prepared.DegradedPredecessor || len(fake.healthTargets) != 1 || !fake.healthPrewrite[0] || len(fake.verifiedTargets) != 1 || fake.dryRuns != 2), "typed predecessor wait did not enter degraded selector: prepared=%+v health=%+v marked=%+v verified=%d dryRuns=%d err=%v", prepared, fake.healthTargets, fake.healthPrewrite, len(fake.verifiedTargets), fake.dryRuns, err)
}

func TestPrepareFailedAtomSuccessorAdoptsOwnedManifestDriftFromHealthyLKG(t *testing.T) {
	plan := boundAPIPlan(t)
	plan.PlanDigest = ""
	plan.Releases[0].SupersedesFailedConfigSHA = strings.Repeat("f", 40)
	unsigned, err := CanonicalJSON(plan)
	mustNoErr(t, err)
	plan.PlanDigest = digestOf(unsigned)
	plan, receipt, rendered, lkg, _ := executionFixtureForPlan(t, plan)
	owned := casOnlyObservation(lkg)
	owned.ImageRef = lkg.ImageRef
	owned.ConfigSHA = lkg.ConfigSHA
	owned.ManifestSHA = lkg.ManifestSHA
	owned.OCIRevision = lkg.OCIRevision
	owned.TemplateDigest = lkg.TemplateDigest
	owned.FieldManagers = append([]string(nil), lkg.FieldManagers...)
	fake := &fakeCluster{observations: []Observation{lkg}, health: []Observation{lkg}, degraded: []Observation{owned, owned}, convergedErrors: []error{errors.New("declared predecessor manifest has not converged"), nil}}
	prepared, err := PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Now().UTC())
	testkit.Requiref(t, !(err != nil || !prepared.DegradedPredecessor || prepared.AlreadyConverged || prepared.Prewrite.ImageRef != lkg.ImageRef || fake.dryRuns != 2), "healthy owned predecessor drift was not adopted: prepared=%+v dryRuns=%d err=%v", prepared, fake.dryRuns, err)
	testkit.Requiref(t, !(len(fake.healthTargets) != 1 || !fake.healthPrewrite[0] || len(fake.converged) != 2 || len(fake.degraded) != 0), "healthy owned predecessor evidence was incomplete: health=%+v marked=%+v converged=%d degraded_remaining=%d", fake.healthTargets, fake.healthPrewrite, len(fake.converged), len(fake.degraded))
}

func TestPrepareFailedAtomSuccessorRecoversMixedLegacyConfigBeforeLKGObservation(t *testing.T) {
	plan := boundAPIPlan(t)
	plan.PlanDigest = ""
	failedSHA := strings.Repeat("f", 40)
	legacyConfigSHA := strings.Repeat("e", 40)
	plan.Releases[0].SupersedesFailedConfigSHA = failedSHA
	unsigned, err := CanonicalJSON(plan)
	mustNoErr(t, err)
	plan.PlanDigest = digestOf(unsigned)
	plan, receipt, rendered, lkg, _ := executionFixtureForPlan(t, plan)
	failed := lkg
	failed.ConfigSHA = legacyConfigSHA
	failed.ManifestSHA = failedSHA
	failed.OCIRevision = failedSHA
	failed.ImageRef = plan.Releases[0].Artifact.Repository + "@" + testDigest
	owned := casOnlyObservation(failed)
	owned.ImageRef = failed.ImageRef
	owned.ConfigSHA = legacyConfigSHA
	owned.ManifestSHA = failedSHA
	owned.OCIRevision = failedSHA
	owned.TemplateDigest = failed.TemplateDigest
	owned.FieldManagers = append([]string(nil), failed.FieldManagers...)
	fake := &fakeCluster{observations: []Observation{failed}, degraded: []Observation{owned, owned}, convergedErrors: []error{nil}}
	prepared, err := PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Now().UTC())
	testkit.Requiref(t, !(err != nil || !prepared.DegradedPredecessor || prepared.AlreadyConverged || prepared.Prewrite.OCIRevision != failedSHA || fake.dryRuns != 2), "exact failed workload was not recovered: prepared=%+v dry_runs=%d err=%v", prepared, fake.dryRuns, err)
	testkit.Requiref(t, !(len(fake.healthTargets) != 0 || len(fake.converged) != 1 || len(fake.degraded) != 0), "failed workload recovery used unexpected evidence: health=%+v converged=%d degraded_remaining=%d", fake.healthTargets, len(fake.converged), len(fake.degraded))
}

func TestMatchesSupersededFailedAtomAcceptsCASBoundLegacyConfigAnnotation(t *testing.T) {
	failedSHA := strings.Repeat("f", 40)
	release := PlanRelease{SupersedesFailedConfigSHA: failedSHA, Artifact: Artifact{Repository: "ghcr.io/example/fugue-api"}}
	exact := Observation{Present: true, ConfigSHA: failedSHA, ManifestSHA: failedSHA, OCIRevision: failedSHA, ImageRef: release.Artifact.Repository + "@" + testDigest}
	testkit.Require(t, exact.MatchesSupersededFailedAtom(release), "exact superseded failed atom was rejected")
	legacyConfig := exact
	legacyConfig.ConfigSHA = strings.Repeat("e", 40)
	testkit.Require(t, legacyConfig.MatchesSupersededFailedAtom(release), "superseded failed atom with a legacy top-level config annotation was rejected")
	for name, mutate := range map[string]func(*Observation){
		"config":   func(value *Observation) { value.ConfigSHA = "invalid" },
		"manifest": func(value *Observation) { value.ManifestSHA = strings.Repeat("e", 40) },
		"revision": func(value *Observation) { value.OCIRevision = strings.Repeat("e", 40) },
		"tag":      func(value *Observation) { value.ImageRef = "ghcr.io/example/fugue-api:latest" },
		"repo":     func(value *Observation) { value.ImageRef = "ghcr.io/example/other@" + testDigest },
	} {
		t.Run(name, func(t *testing.T) {
			candidate := exact
			mutate(&candidate)
			testkit.Require(t, !candidate.MatchesSupersededFailedAtom(release), "partial failed atom identity was accepted")
		})
	}
}

func TestPrepareOrdinarySuccessorRejectsOwnedManifestDriftFromHealthyLKG(t *testing.T) {
	plan, receipt, rendered, lkg, _ := executionFixture(t)
	owned := casOnlyObservation(lkg)
	owned.ImageRef = lkg.ImageRef
	owned.ConfigSHA = lkg.ConfigSHA
	owned.ManifestSHA = lkg.ManifestSHA
	owned.OCIRevision = lkg.OCIRevision
	owned.TemplateDigest = lkg.TemplateDigest
	owned.FieldManagers = append([]string(nil), lkg.FieldManagers...)
	fake := &fakeCluster{observations: []Observation{lkg}, health: []Observation{lkg}, degraded: []Observation{owned, owned}, convergedErrors: []error{errors.New("declared predecessor manifest has not converged")}}
	testkit.ErrContains(t, testkit.Err(PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Now().UTC())), "has not converged", "ordinary successor accepted healthy predecessor manifest drift")
	testkit.Requiref(t, !(len(fake.degraded) != 2 || fake.dryRuns != 0), "ordinary successor entered owned recovery: degraded_remaining=%d dryRuns=%d", len(fake.degraded), fake.dryRuns)
}

func TestPrepareFailedAtomSuccessorRejectsUntypedReadyCountMismatch(t *testing.T) {
	plan, receipt, rendered, lkg, _ := executionFixture(t)
	fake := &fakeCluster{observations: []Observation{lkg}, healthErrors: []error{errors.New("ready workload pod count mismatch: got=0 want=1")}}
	testkit.ErrContains(t, testkit.Err(PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0))), "ready workload pod count mismatch", "untyped predecessor error was accepted")
	testkit.Requiref(t, !(len(fake.verifiedTargets) != 0 || len(fake.casManifests) != 0 || fake.dryRuns != 0), "untyped predecessor error entered degraded recovery: verified=%d cas=%d dryRuns=%d", len(fake.verifiedTargets), len(fake.casManifests), fake.dryRuns)
}

func TestPrepareDegradedPredecessorRejectsIndependentNonRetryWithoutFailedAtom(t *testing.T) {
	plan, receipt, rendered, lkg, _ := executionFixture(t)
	degraded := casOnlyObservation(lkg)
	fake := &fakeCluster{observations: []Observation{lkg}, healthErrors: []error{fmt.Errorf("%w: ready workload pod count mismatch: got=0 want=1", ErrDegradedPredecessorHealth)}, cas: []Observation{degraded, degraded}}
	_, err := PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0))
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "requires an explicit same-LKG retry or failed-release successor")), "ordinary independent release must fail at preparation with actionable recovery intent: %v", err)
	testkit.Requiref(t, !(len(fake.verifiedTargets) != 0 || len(fake.casManifests) != 0 || fake.dryRuns != 0 || fake.applies != 0), "unauthorized recovery reached artifact/CAS/dry-run/apply: %+v", fake)
}

func TestPrepareAndExecuteRecoverAnExactDegradedSameLKGPredecessor(t *testing.T) {
	plan, receipt, rendered, lkg, forward := retryExecutionFixture(t)
	degraded := casOnlyObservation(lkg)
	fake := &fakeCluster{cas: []Observation{degraded, degraded}}
	prepared, err := PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0))
	testkit.Requiref(t, !(err != nil || !prepared.DegradedPredecessor || prepared.AlreadyConverged || fake.dryRuns != 2 || len(fake.verifiedTargets) != 1), "prepare degraded predecessor: plan=%+v dryRuns=%d verified=%d err=%v", prepared, fake.dryRuns, len(fake.verifiedTargets), err)
	testkit.Requiref(t, !(fake.verifiedTargets[0] != prepared.LKG || len(fake.converged) != 1), "degraded predecessor identity was not verified exactly: verified=%+v converged=%d", fake.verifiedTargets, len(fake.converged))
	current := casOnlyObservation(lkg)
	current.ResourceVersion = "11"
	current.Resources[0].ResourceVersion = "11"
	fake.cas = []Observation{current}
	fake.health = []Observation{forward}
	result := Execute(context.Background(), fake, plan, prepared, rendered.Forward, rendered.LKG)
	testkit.Requiref(t, !(result.Status != "verified" || result.Reason != "forward-verified" || result.ForwardApplyCount != 1 || fake.applies != 1), "degraded predecessor did not execute with a fresh CAS: result=%+v applies=%d", result, fake.applies)
}

func TestPrepareAndExecuteRecoverAnOwnedDegradedPriorAttempt(t *testing.T) {
	plan, receipt, rendered, lkg, forward := retryExecutionFixture(t)
	legacyCAS := casOnlyObservation(lkg)
	prior := casOnlyObservation(lkg)
	prior.ImageRef = "ghcr.io/example/fugue-api@sha256:" + strings.Repeat("9", 64)
	prior.ConfigSHA = strings.Repeat("9", 40)
	prior.ManifestSHA = prior.ConfigSHA
	prior.OCIRevision = prior.ConfigSHA
	prior.TemplateDigest = "sha256:" + strings.Repeat("8", 64)
	prior.FieldManagers = []string{plan.Releases[0].Workload.FieldManager}
	fake := &fakeCluster{cas: []Observation{legacyCAS}, degraded: []Observation{prior, prior}, convergedErrors: []error{errors.New("live is not the declared LKG"), nil}}
	prepared, err := PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0))
	testkit.Requiref(t, !(err != nil || !prepared.DegradedPredecessor || prepared.Prewrite.ImageRef != prior.ImageRef || fake.dryRuns != 2), "prepare owned degraded predecessor: plan=%+v dryRuns=%d err=%v", prepared, fake.dryRuns, err)
	current := prior
	current.ResourceVersion = "11"
	current.Resources = append([]ResourceObservation(nil), prior.Resources...)
	current.Resources[0].ResourceVersion = "11"
	fake.degraded = []Observation{current}
	fake.convergedErrors = []error{nil}
	fake.health = []Observation{forward}
	result := Execute(context.Background(), fake, plan, prepared, rendered.Forward, rendered.LKG)
	testkit.Requiref(t, !(result.Status != "verified" || result.Reason != "forward-verified" || result.ForwardApplyCount != 1 || fake.applies != 1), "owned degraded predecessor did not execute: result=%+v applies=%d", result, fake.applies)
}

func TestPrepareOwnedDegradedPriorAttemptRejectsOwnershipAndSpecDrift(t *testing.T) {
	plan, receipt, rendered, lkg, _ := retryExecutionFixture(t)
	legacyCAS := casOnlyObservation(lkg)
	prior := casOnlyObservation(lkg)
	prior.ImageRef = "ghcr.io/example/fugue-api@sha256:" + strings.Repeat("9", 64)
	prior.ConfigSHA = strings.Repeat("9", 40)
	prior.ManifestSHA = prior.ConfigSHA
	prior.OCIRevision = prior.ConfigSHA
	prior.TemplateDigest = "sha256:" + strings.Repeat("8", 64)
	fake := &fakeCluster{cas: []Observation{legacyCAS}, degraded: []Observation{prior}, convergedErrors: []error{errors.New("live is not the declared LKG")}}
	testkit.ErrContains(t, testkit.Err(PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0))), "field manager", "unowned degraded predecessor was accepted")
	prior.FieldManagers = []string{plan.Releases[0].Workload.FieldManager}
	drift := prior
	drift.Resources = append([]ResourceObservation(nil), prior.Resources...)
	drift.Resources[0].ObjectDigest = "sha256:" + strings.Repeat("7", 64)
	fake = &fakeCluster{cas: []Observation{legacyCAS}, degraded: []Observation{prior, drift}, convergedErrors: []error{errors.New("live is not the declared LKG"), nil}}
	testkit.ErrContains(t, testkit.Err(PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0))), "identity changed", "changing owned predecessor was accepted")
}

func TestPrepareDegradedPredecessorFailsClosedOnArtifactOrSpecDrift(t *testing.T) {
	plan, receipt, rendered, lkg, _ := retryExecutionFixture(t)
	degraded := casOnlyObservation(lkg)
	fake := &fakeCluster{verifyErrors: []error{errors.New("wrong OCI revision")}}
	if _, err := PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0)); err == nil || !strings.Contains(err.Error(), "verify degraded predecessor artifact") || fake.dryRuns != 0 {
		t.Fatalf("unverified predecessor was accepted: dryRuns=%d err=%v", fake.dryRuns, err)
	}
	drift := degraded
	drift.Resources = append([]ResourceObservation(nil), degraded.Resources...)
	drift.Resources[0].ObjectDigest = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	fake = &fakeCluster{cas: []Observation{degraded, drift}}
	if _, err := PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0)); err == nil || !strings.Contains(err.Error(), "identity changed") || fake.dryRuns != 0 {
		t.Fatalf("changing predecessor spec was accepted: dryRuns=%d err=%v", fake.dryRuns, err)
	}
}

func TestExecuteDegradedPredecessorRejectsSpecDriftBeforeApply(t *testing.T) {
	plan, receipt, rendered, lkg, _ := retryExecutionFixture(t)
	degraded := casOnlyObservation(lkg)
	fake := &fakeCluster{cas: []Observation{degraded, degraded}}
	prepared := testkit.Must(PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0)))(t)
	drift := casOnlyObservation(lkg)
	drift.Resources[0].ObjectDigest = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	fake.cas = []Observation{drift}
	result := Execute(context.Background(), fake, plan, prepared, rendered.Forward, rendered.LKG)
	testkit.Requiref(t, !(result.Status != "failed-no-write" || result.Reason != "prewrite-cas-drift" || result.ForwardApplyCount != 0 || fake.applies != 0), "degraded predecessor drift reached apply: result=%+v applies=%d", result, fake.applies)
}

func TestPrepareAndExecuteReconcileAForwardThatAlreadyConverged(t *testing.T) {
	plan, receipt, rendered, _, forward := executionFixture(t)
	fake := &fakeCluster{observations: []Observation{forward}, health: []Observation{forward}}
	prepared, err := PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0))
	testkit.Requiref(t, !(err != nil || !prepared.AlreadyConverged || fake.dryRuns != 2), "prepare converged target: plan=%+v dryRuns=%d err=%v", prepared, fake.dryRuns, err)
	fake.observations = []Observation{forward}
	fake.health = []Observation{forward}
	result := Execute(context.Background(), fake, plan, prepared, rendered.Forward, rendered.LKG)
	testkit.Requiref(t, !(result.Status != "verified" || result.Reason != "forward-already-converged" || result.ForwardApplyCount != 0 || result.LKGApplyCount != 0 || fake.applies != 0), "already-converged target was not reconciled read-only: %+v applies=%d", result, fake.applies)
}

func TestReadOnlyExecutionReconcileVerifiesForwardWithoutMutation(t *testing.T) {
	plan, receipt, rendered, lkg, forward := executionFixture(t)
	fake := &fakeCluster{observations: []Observation{lkg, lkg}, health: []Observation{lkg}}
	prepared := testkit.Must(PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0)))(t)
	fake.observations = []Observation{forward}
	fake.health = []Observation{forward}
	result := ReconcileExecution(context.Background(), fake, plan, prepared, rendered.Forward, rendered.LKG)
	testkit.Requiref(t, !(result.Status != "verified" || result.Reason != "forward-reconciled-after-executor-failure" || fake.applies != 0), "forward reconcile mutated or failed: %+v applies=%d", result, fake.applies)
}

func TestReadOnlyExecutionReconcileReportsLKGWithoutRetryingForward(t *testing.T) {
	plan, receipt, rendered, lkg, _ := executionFixture(t)
	fake := &fakeCluster{observations: []Observation{lkg, lkg}, health: []Observation{lkg}}
	prepared := testkit.Must(PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0)))(t)
	fake.observations = []Observation{lkg}
	fake.cas = []Observation{lkg}
	fake.health = []Observation{lkg}
	result := ReconcileExecution(context.Background(), fake, plan, prepared, rendered.Forward, rendered.LKG)
	testkit.Requiref(t, !(result.Status != "failed-no-write" || result.Reason != "executor-failure-no-write-observed" || fake.applies != 0), "LKG reconcile retried or misclassified: %+v applies=%d", result, fake.applies)
}

func TestForwardOnlyResourcesBlockLKGTerminalReconcileUntilDeleted(t *testing.T) {
	identity := ResourceIdentity{APIVersion: "v1", Kind: "Service", Namespace: "fugue-system", Name: "api-tls"}
	before := Observation{Resources: []ResourceObservation{{Identity: identity}}}
	current := Observation{Resources: []ResourceObservation{{Identity: identity, Present: true, UID: "uid", ResourceVersion: "10"}}}
	testkit.Require(t, forwardOnlyResourcesRemain(before, current), "forward-only resource was ignored during LKG reconcile")
	current.Resources[0].Present = false
	current.Resources[0].UID = ""
	current.Resources[0].ResourceVersion = ""
	testkit.Require(t, !forwardOnlyResourcesRemain(before, current), "absent forward-only resource blocked LKG reconcile")
}

func TestExecuteCompensatesUnhealthyForwardExactlyOnce(t *testing.T) {
	plan, receipt, rendered, lkg, forward := executionFixture(t)
	fake := &fakeCluster{observations: []Observation{lkg, lkg}, health: []Observation{lkg}}
	prepared, err := PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0))
	mustNoErr(t, err)
	unhealthy := forward
	unhealthy.Ready = 1
	fresh := casOnlyObservation(forward)
	fresh.ResourceVersion, fresh.Resources[0].ResourceVersion = "12", "12"
	fake.cas = []Observation{casOnlyObservation(lkg), fresh}
	fake.health = []Observation{unhealthy, lkg}
	fake.healthErrors = []error{errors.New("rollout unhealthy"), nil}
	result := Execute(context.Background(), fake, plan, prepared, rendered.Forward, rendered.LKG)
	testkit.Requiref(t, !(result.Status != "compensated" || result.ForwardApplyCount != 1 || result.LKGApplyCount != 1 || fake.applies != 2), "unexpected compensation result: %+v applies=%d", result, fake.applies)
	item, err := ResourceSetItem(fake.appliedManifests[1], fresh.Primary)
	testkit.Requiref(t, !(err != nil || item["metadata"].(map[string]any)["resourceVersion"] != "12"), "compensation failed to use the fresh status-only CAS: %v", err)
}

func TestRefreshRollbackCASRefusesSpecOwnershipOrWorkloadDrift(t *testing.T) {
	plan, _, rendered, _, forward := executionFixture(t)
	for name, modify := range map[string]func(*Observation){
		"spec":      func(o *Observation) { o.Resources[0].ObjectDigest = testDigest },
		"owner":     func(o *Observation) { o.Resources[0].FieldManagers = []string{"other"} },
		"recreated": func(o *Observation) { o.UID, o.Resources[0].UID = "replacement", "replacement" },
	} {
		t.Run(name, func(t *testing.T) {
			fresh := casOnlyObservation(forward)
			modify(&fresh)
			cluster := &fakeCluster{cas: []Observation{fresh}}
			testkit.WantErr(t, testkit.Err(refreshRollbackCAS(context.Background(), cluster, plan.Releases[0], rendered.Forward, forward)), "drift was accepted as a status-only update")
		})
	}
}

func TestExecuteUsesCASOnlyObservationToCompensateAnUnhealthyObject(t *testing.T) {
	plan, receipt, rendered, lkg, forward := executionFixture(t)
	fake := &fakeCluster{observations: []Observation{lkg, lkg}, health: []Observation{lkg}}
	prepared := testkit.Must(PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0)))(t)
	fake.observations = []Observation{lkg}
	fake.health = []Observation{{}, lkg}
	fake.healthErrors = []error{errors.New("failed workload has no healthy pod"), nil}
	fake.cas = []Observation{casOnlyObservation(lkg), forward}
	result := Execute(context.Background(), fake, plan, prepared, rendered.Forward, rendered.LKG)
	testkit.Requiref(t, !(result.Status != "compensated" || result.LKGApplyCount != 1 || fake.applies != 2 || fake.deleteCreated != 1 || len(fake.cas) != 0), "failed workload was not UID/RV-bound for compensation: %+v applies=%d", result, fake.applies)
}

func TestExecuteFailsClosedOnPrewriteDriftWithoutApply(t *testing.T) {
	plan, receipt, rendered, lkg, _ := executionFixture(t)
	fake := &fakeCluster{observations: []Observation{lkg, lkg}, health: []Observation{lkg}}
	prepared := testkit.Must(PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0)))(t)
	drift := lkg
	drift.ResourceVersion = "12"
	fake.observations = []Observation{drift}
	result := Execute(context.Background(), fake, plan, prepared, rendered.Forward, rendered.LKG)
	testkit.Requiref(t, !(result.Status != "failed-no-write" || result.Reason != "prewrite-cas-drift" || fake.applies != 0), "prewrite drift did not stop before write: %+v", result)
}

func TestExecuteClassifiesPrewriteObservationFailureAsNoWrite(t *testing.T) {
	plan, receipt, rendered, lkg, _ := executionFixture(t)
	fake := &fakeCluster{observations: []Observation{lkg, lkg}, health: []Observation{lkg}}
	prepared := testkit.Must(PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0)))(t)
	fake.observationErrors = []error{errors.New("transient observation failure")}
	result := Execute(context.Background(), fake, plan, prepared, rendered.Forward, rendered.LKG)
	testkit.Requiref(t, !(result.Status != "failed-no-write" || result.Reason != "prewrite-cas-drift" || result.ForwardApplyCount != 0 || result.LKGApplyCount != 0 || fake.applies != 0), "prewrite observation failure retained a false recovery fence: result=%+v applies=%d", result, fake.applies)
}

func TestExecuteRecapturesOnlyResourceCASBeforeFirstWrite(t *testing.T) {
	plan, receipt, rendered, lkg, forward := executionFixture(t)
	fake := &fakeCluster{observations: []Observation{lkg, lkg}, health: []Observation{lkg}}
	prepared := testkit.Must(PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0)))(t)
	fake.cas = []Observation{casOnlyObservation(lkg)}
	fake.observationErrors = []error{errors.New("full observation must not be repeated")}
	fake.health = []Observation{forward}
	result := Execute(context.Background(), fake, plan, prepared, rendered.Forward, rendered.LKG)
	testkit.Requiref(t, !(result.Status != "verified" || result.Reason != "forward-verified" || fake.applies != 1 || len(fake.observationErrors) != 1), "execute repeated full prewrite observation: result=%+v applies=%d observationErrors=%d", result, fake.applies, len(fake.observationErrors))
}

func TestExecuteRetainsRecoveryRequiredWhenLKGUnproven(t *testing.T) {
	plan, receipt, rendered, lkg, forward := executionFixture(t)
	fake := &fakeCluster{observations: []Observation{lkg, lkg}, health: []Observation{lkg}}
	prepared := testkit.Must(PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0)))(t)
	unhealthy := forward
	unhealthy.Ready = 0
	fake.cas = []Observation{casOnlyObservation(lkg), casOnlyObservation(forward)}
	fake.health = []Observation{unhealthy, unhealthy}
	fake.healthErrors = []error{errors.New("forward unhealthy"), errors.New("LKG unknown")}
	fake.applyErrors = []error{nil, errors.New("rollback write did not commit")}
	result := Execute(context.Background(), fake, plan, prepared, rendered.Forward, rendered.LKG)
	testkit.Requiref(t, !(result.Status != "recovery-required" || result.Reason != "lkg-unproven" || !strings.Contains(result.FailureDetail, "forward: forward unhealthy") || !strings.Contains(result.FailureDetail, "rollback: LKG apply: rollback write did not commit; LKG health: LKG unknown") || fake.applies != 2), "unproven rollback was not retained: %+v", result)
}

func TestExecuteRollbackConvergenceIgnoresRendererEvidence(t *testing.T) {
	plan, receipt, rendered, lkg, forward := executionFixture(t)
	fake := &fakeCluster{observations: []Observation{lkg, lkg}, health: []Observation{lkg}}
	prepared := testkit.Must(PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0)))(t)
	unhealthy := forward
	unhealthy.Ready = 0
	fake.cas = []Observation{casOnlyObservation(lkg), casOnlyObservation(forward)}
	fake.health = []Observation{unhealthy, lkg}
	fake.healthErrors = []error{errors.New("forward unhealthy"), nil}
	fake.converged = nil
	result := Execute(context.Background(), fake, plan, prepared, rendered.Forward, rendered.LKG)
	testkit.Requiref(t, !(result.Status != "compensated" || result.Reason != "forward-unhealthy-lkg-restored" || fake.applies != 2), "healthy LKG rollback was not proven: result=%+v applies=%d", result, fake.applies)
	testkit.Requiref(t, len(fake.converged) == 2, "unexpected convergence checks: %d", len(fake.converged))
	rollbackWitness := string(fake.converged[1])
	testkit.NotContainsAny(t, rollbackWitness, "fugue.pro/production-config-sha", "fugue.pro/release-plan-digest", "fugue.pro/artifact-receipt-digest")
}

func TestCombinedFailureDetailRetainsBothBoundedFailures(t *testing.T) {
	detail := combinedFailureDetail(strings.Repeat("f", 600), strings.Repeat("r", 600))
	testkit.Requiref(t, !(len(detail) > 512 || !strings.HasPrefix(detail, "forward: ") || !strings.Contains(detail, "; rollback: ") || !strings.HasSuffix(detail, strings.Repeat("r", 245))), "combined failure detail lost a terminal phase: len=%d detail=%q", len(detail), detail)
}

func TestFirstInstallCompensatesToUIDBoundAbsentLKG(t *testing.T) {
	registry := testRegistry()
	plan, err := BuildPlan(registry, testSHA1, testSHA2, []string{"cmd/fugue-api/main.go", "deploy/releases/api/intent.json"})
	mustNoErr(t, err)
	plan, err = BindIntents(registry, plan, map[string]Intent{"api": {APIVersion: IntentAPIVersion, Kind: IntentKind, Component: "api", Generation: 1, ExpectedPreviousPresent: false, Rollback: "previous-git-lkg"}}, nil, nil)
	mustNoErr(t, err)
	verification := RegistryVerification{Image: "ghcr.io/example/fugue-api@sha256:" + string(bytes.Repeat([]byte{'b'}, 64)), IndexDigest: "sha256:" + string(bytes.Repeat([]byte{'b'}, 64)), ManifestDigest: "sha256:" + string(bytes.Repeat([]byte{'c'}, 64)), ConfigDigest: "sha256:" + string(bytes.Repeat([]byte{'d'}, 64)), OCIRevision: testSHA2, Platform: "linux/amd64", Verification: "registry_manifest_config_and_layer_get", BlobCount: 2, LayerProbeCount: 1, RequestCount: 5, TotalLayerBytes: 10}
	receipt, err := MaterializeArtifactReceipt(plan, "api", verification)
	mustNoErr(t, err)
	base := []byte(`{"apiVersion":"release.fugue.dev/v2","items":[{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"fugue-fugue-api","namespace":"fugue-system"},"spec":{"replicas":2,"strategy":{"type":"RollingUpdate"},"template":{"metadata":{},"spec":{"containers":[{"image":"placeholder","name":"api"}]}}}}],"kind":"ComponentResourceSet"}`)
	rendered, err := RenderManifests(plan, "api", receipt, bytes.NewReader(base), nil)
	mustNoErr(t, err)
	absent := Observation{Present: false, Primary: ResourceIdentity{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "fugue-system", Name: "fugue-fugue-api"}, Resources: []ResourceObservation{{Identity: ResourceIdentity{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "fugue-system", Name: "fugue-fugue-api"}}}}
	fake := &fakeCluster{observations: []Observation{absent}}
	prepared, err := PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Unix(1, 0))
	testkit.Requiref(t, !(err != nil || fake.dryRuns != 1 || prepared.LKG.Present), "prepare first install: plan=%+v dryRuns=%d err=%v", prepared, fake.dryRuns, err)
	testkit.Requiref(t, !(len(fake.observedManifests) != 1 || !bytes.Equal(fake.observedManifests[0], rendered.Forward)), "first-install CAS did not use the forward resource schema: %d observations", len(fake.observedManifests))
	forward := stableObservation("new-uid", "10", receipt.ImmutableRef, testSHA2)
	forward.Ready = 0
	fake.cas = []Observation{absent, casOnlyObservation(forward)}
	fake.observations = []Observation{absent}
	fake.health = []Observation{forward}
	fake.healthErrors = []error{errors.New("new component unhealthy")}
	result := Execute(context.Background(), fake, plan, prepared, rendered.Forward, rendered.LKG)
	testkit.Requiref(t, !(result.Status != "compensated" || result.LKGApplyCount != 1 || result.Final.Present), "first install did not return to absent LKG: %+v", result)
}

func TestBindManifestCASPreservesDesiredSpec(t *testing.T) {
	manifest := []byte(`{"apiVersion":"release.fugue.dev/v2","items":[{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"fugue-fugue-api","namespace":"fugue-system"},"spec":{"replicas":2}}],"kind":"ComponentResourceSet"}`)
	observation := stableObservation("uid-1", "42", "ghcr.io/example/fugue-api@"+testDigest, testSHA1)
	bound, err := BindManifestCAS(manifest, observation)
	testkit.Requiref(t, !(err != nil || !bytes.Contains(bound, []byte(`"resourceVersion":"42"`)) || !bytes.Contains(bound, []byte(`"uid":"uid-1"`))), "resource-set CAS binding failed: %v %s", err, bound)
	observation.ResourceVersion = "0"
	observation.Resources[0].ResourceVersion = "0"
	testkit.WantErr(t, testkit.Err(BindManifestCAS(manifest, observation)), "invalid resourceVersion was accepted")
}

func TestAbsentLKGAllowsOnlyExplicitRetainedPVC(t *testing.T) {
	primary := ResourceIdentity{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "fugue-system", Name: "edge-control"}
	observation := Observation{Present: false, Primary: primary, Resources: []ResourceObservation{{Identity: primary}, {Identity: ResourceIdentity{APIVersion: "v1", Kind: "PersistentVolumeClaim", Namespace: "fugue-system", Name: "edge-control-state"}, Present: true, RetainOnRollback: true, UID: "pvc-uid", ResourceVersion: "9", ObjectDigest: "sha256:" + string(bytes.Repeat([]byte{'a'}, 64)), FieldManagers: []string{"fugue-edge-control-declarative"}}}}
	if err := observation.ValidateMustBeStable(); err != nil || !observation.Matches(TargetIdentity{Present: false}, PlanRelease{}, true) {
		t.Fatalf("retained PVC did not preserve absent workload LKG: %v %+v", err, observation)
	}
	observation.Resources[1].RetainOnRollback = false
	testkit.Require(t, !observation.Matches(TargetIdentity{Present: false}, PlanRelease{}, true), "ordinary present resource was accepted as an absent LKG")
}

func bytesReader(value []byte) *bytes.Reader { return bytes.NewReader(value) }

func TestDisconnectedFrontRequiresAnExactInstalledPredecessor(t *testing.T) {
	plan, _, rendered, previous, _ := executionFixture(t)
	release := plan.Releases[0]
	release.UnreadyFrontGuardDigest = testDigest
	testkit.WantErr(t, release.validateFrontRecovery(), "non-Front recovery accepted")
	release.ComponentID = "edge-client-front-test"
	release.Workload.Kind, release.Workload.Container = "DaemonSet", "edge-front"
	release.Workload.Replicas = 0
	release.Health = []HealthProbe{{Type: "daemonset"}, {Type: "pod-http"}}
	testkit.NoErr(t, release.validateFrontRecovery(), "isolated direct Front")
	for _, change := range []func(*PlanRelease){
		func(r *PlanRelease) { r.UnreadyFrontGuardDigest = "not-a-digest" },
		func(r *PlanRelease) { r.RetrySameLKG = true },
		func(r *PlanRelease) { r.Delivery = &Delivery{Writer: "guardian"} },
		func(r *PlanRelease) { r.Health = r.Health[:1] },
	} {
		modified := release
		change(&modified)
		testkit.WantErr(t, modified.validateFrontRecovery(), "invalid standby recovery bound")
	}
	installed := casOnlyObservation(previous)
	installed.ImageRef, installed.ConfigSHA = previous.ImageRef, previous.ConfigSHA
	installed.ManifestSHA, installed.OCIRevision = previous.ManifestSHA, previous.OCIRevision
	installed.TemplateDigest, installed.FieldManagers = previous.TemplateDigest, previous.FieldManagers
	prepare := func(fake *fakeCluster) error {
		_, err := prepareDegradedPredecessor(context.Background(), fake, release, release.PredecessorIdentity(), rendered.Forward, rendered.LKG)
		return err
	}
	fake := &fakeCluster{degraded: []Observation{installed, installed}}
	testkit.NoErr(t, prepare(fake), "two exact isolated observations with a converged LKG")
	testkit.Require(t, len(fake.degraded) == 0 && len(fake.converged) == 1 && len(fake.verifiedTargets) == 1, "must bind artifact, both reads and LKG")
	for _, change := range []func(*Observation){
		func(o *Observation) { o.ImageRef = "" },
		func(o *Observation) { o.ManifestSHA = testSHA2 },
		func(o *Observation) { o.UID = "changed" },
		func(o *Observation) { o.Generation++ },
	} {
		drift := installed
		change(&drift)
		testkit.WantErr(t, prepare(&fakeCluster{degraded: []Observation{installed, drift}}), "standby identity drift accepted")
	}
	drift := &fakeCluster{degraded: []Observation{installed, installed, installed}, convergedErrors: []error{errors.New("drift")}}
	testkit.ErrContains(t, prepare(drift), "differs from its installed manifest", "must not fall back to owned or retired-slot recovery")
}

func TestStandbyRecoveryAfterRollbackStillRequiresInstalledArtifact(t *testing.T) {
	prior := Intent{ExpectedPreviousPresent: true, ExpectedPreviousConfigSHA: testSHA1, UnreadyFrontGuardDigest: testDigest}
	current := prior
	current.UnreadyFrontGuardDigest = "sha256:" + string(bytes.Repeat([]byte{'e'}, 64))
	current.SupersedesFailedConfigSHA = testSHA2
	testkit.NoErr(t, validateStandbySuccessor(current, prior, testSHA2))
	for _, change := range []func(*Intent){
		func(i *Intent) { i.UnreadyFrontGuardDigest = prior.UnreadyFrontGuardDigest },
		func(i *Intent) { i.SupersedesFailedConfigSHA = testSHA1 },
		func(i *Intent) { i.ExpectedPreviousImageDigest = testDigest },
	} {
		other := current
		change(&other)
		testkit.WantErr(t, validateStandbySuccessor(other, prior, testSHA2), "stale guard or predecessor mismatch")
	}
	plan, _, _, previous, _ := executionFixture(t)
	release := plan.Releases[0]
	release.UnreadyFrontGuardDigest = current.UnreadyFrontGuardDigest
	testkit.NoErr(t, previous.CheckPredecessor(release))
	release.SupersedesFailedConfigSHA = previous.ConfigSHA
	release.ExpectedPreviousConfigSHA = testSHA2
	if release.ExpectedPreviousConfigSHA == previous.ConfigSHA {
		release.ExpectedPreviousConfigSHA = testSHA1
	}
	testkit.WantErr(t, previous.CheckPredecessor(release), "failed attempt cannot satisfy an isolated standby predecessor")
	testkit.WantErr(t, previous.ValidateDegradedPredecessor(release), "non-installed recovery cannot execute")
}

// A failed replacement can leave a ready old ReplicaSet and the unready
// rollback ReplicaSet at the same source. The image has already been
// verified as the predecessor. Asking about the candidate would verify
// the same digest against an unrelated source revision.
func TestPrepareRecoveryWithSurvivingReadyPodAndUnavailableReplacement(t *testing.T) {
	plan := boundAPIPlan(t)
	plan.PlanDigest = ""
	plan.Releases[0].SupersedesFailedConfigSHA = strings.Repeat("f", 40)
	unsigned, err := CanonicalJSON(plan)
	mustNoErr(t, err)
	plan.PlanDigest = digestOf(unsigned)
	plan, receipt, rendered, lkg, forward := executionFixtureForPlan(t, plan)
	lkg.Unavailable = 1
	rollback := casOnlyObservation(lkg)
	fake := &fakeCluster{observations: []Observation{lkg}, cas: []Observation{rollback, rollback, rollback}}
	prepared, err := PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Now().UTC())
	mustNoErr(t, err)
	if !prepared.DegradedPredecessor || prepared.AlreadyConverged || len(fake.healthTargets) != 0 ||
		len(fake.verifiedTargets) != 1 || fake.verifiedTargets[0] != prepared.LKG || fake.dryRuns != 2 {
		t.Fatalf("wrong recovery path: degraded=%t converged=%t health=%v verified=%v dry runs=%d",
			prepared.DegradedPredecessor, prepared.AlreadyConverged, fake.healthTargets, fake.verifiedTargets, fake.dryRuns)
	}
	fake.health = []Observation{forward}
	result := Execute(context.Background(), fake, plan, prepared, rendered.Forward, rendered.LKG)
	if result.Status != "verified" || fake.applies != 1 || len(fake.healthTargets) != 1 || fake.healthTargets[0] != prepared.Forward {
		t.Fatalf("expected a single apply and a verified new target, got %+v", result)
	}
}

func TestUnavailableReplacementCannotAuthorizeRecoveryOrHideDrift(t *testing.T) {
	plan, receipt, rendered, lkg, _ := executionFixture(t)
	lkg.Unavailable = 1
	fake := &fakeCluster{observations: []Observation{lkg}}
	_, err := PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Now().UTC())
	if err == nil || !errors.Is(err, ErrDegradedPredecessorHealth) || fake.applies != 0 || fake.dryRuns != 0 || len(fake.verifiedTargets) != 0 || len(fake.healthTargets) != 0 {
		t.Fatalf("unexpected recovery without a failed intent: %v", err)
	}
	plan.PlanDigest = ""
	plan.Releases[0].SupersedesFailedConfigSHA = strings.Repeat("f", 40)
	raw, err := CanonicalJSON(plan)
	mustNoErr(t, err)
	plan.PlanDigest = digestOf(raw)
	plan, receipt, rendered, lkg, _ = executionFixtureForPlan(t, plan)
	lkg.Unavailable = 1
	first, second := casOnlyObservation(lkg), casOnlyObservation(lkg)
	second.UID = "different-workload"
	fake = &fakeCluster{observations: []Observation{lkg}, cas: []Observation{first, second}}
	_, err = PrepareExecution(context.Background(), fake, plan, "api", receipt, rendered, time.Now().UTC())
	if err == nil || fake.applies != 0 || fake.dryRuns != 0 || len(fake.verifiedTargets) != 1 {
		t.Fatalf("degraded rollout did not stop on a change of workload owner: %v", err)
	}
}
