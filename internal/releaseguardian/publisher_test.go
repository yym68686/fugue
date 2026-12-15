package releaseguardian

import (
	"bytes"
	"context"
	"errors"
	"fugue/internal/declarativerelease"
	"fugue/internal/testkit"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	kubernetesfake "k8s.io/client-go/kubernetes/fake"
	"strings"
	"testing"
	"time"
)

func TestPublishDesiredCreatesImmutableRecordAndRejectsUnsettledSuccessor(t *testing.T) {
	now := time.Date(2026, 8, 10, 20, 0, 0, 0, time.UTC)
	key := Key{Component: "edge-control-de", Group: "de"}
	stableData, stableRecord, stableArtifact, stableTarget := guardianStableFixture(t, key, now)
	recordName := monitorRecordNameFromDigest(key.Component, stableRecord.RecordDigest)
	immutable := true
	state := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "fugue-release-monitor-edge-control-de", Namespace: "fugue-system", UID: types.UID("state-uid"), ResourceVersion: "10"}, Data: map[string]string{"recordName": recordName, "state.json": `{}`}}
	recordMap := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: recordName, Namespace: "fugue-system", Labels: map[string]string{"fugue.pro/component": key.Component}}, Immutable: &immutable, Data: stableData}
	replicas := int32(1)
	deployment := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "edge-control-de", Namespace: "fugue-system", Annotations: map[string]string{"fugue.pro/production-config-sha": stableTarget.ConfigSHA}, Generation: 4},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas, Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "edge-control-de"}},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "edge-control-de"}, Annotations: map[string]string{"fugue.pro/oci-revision": stableTarget.OCIRevision}}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "edge-control", Image: stableTarget.ImageRef}}}},
		},
		Status: appsv1.DeploymentStatus{ObservedGeneration: 4, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1},
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "edge-control-de-1", Namespace: "fugue-system", Labels: map[string]string{"app": "edge-control-de"}}, Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}, ContainerStatuses: []corev1.ContainerStatus{{Name: "edge-control", ImageID: stableTarget.ImageRef, RestartCount: 0}}}}
	ready := true
	slice := &discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Name: "api-1", Namespace: "fugue-system", Labels: map[string]string{discoveryv1.LabelServiceName: "fugue-fugue"}}, Endpoints: []discoveryv1.Endpoint{{Conditions: discoveryv1.EndpointConditions{Ready: &ready}}}}
	client := kubernetesfake.NewSimpleClientset(state, recordMap, deployment, pod, slice)
	store, err := NewKubeStore(client, []TargetConfig{{Key: key, Namespace: "fugue-system", MonitorComponent: key.Component, DependencyService: "fugue-fugue"}})
	mustNoErr(t, err)
	store.now = func() time.Time { return now }
	healthRaw, _ := declarativerelease.CanonicalJSON(stableDataHealth(t, stableData))
	stableGuardian, err := NewReleaseRecord(key, stableTarget.ConfigSHA, stableArtifact.TopDigest, stableRecord.ForwardManifestDigest, stableRecord.RecordDigest, digest(healthRaw))
	mustNoErr(t, err)
	canonicalStable, canonicalMonitor, err := canonicalStableReleaseRecord(key, stableData)
	testkit.Requiref(t, !(err != nil || canonicalStable != stableGuardian || canonicalMonitor != stableRecord), "canonical stable record=%+v monitor=%+v err=%v", canonicalStable, canonicalMonitor, err)
	equivalentAlias, err := NewReleaseRecord(key, stableTarget.ConfigSHA, stableArtifact.TopDigest, stableRecord.ForwardManifestDigest, otherDigest, digest(healthRaw))
	testkit.Requiref(t, !(err != nil || equivalentAlias.RecordDigest == canonicalStable.RecordDigest), "equivalent historical alias was not distinct: alias=%+v err=%v", equivalentAlias, err)
	canary, err := NewCanaryResult(stableGuardian, HealthHealthy, testDigest, now, now.Add(time.Minute))
	mustNoErr(t, err)
	canaryRaw, _ := declarativerelease.CanonicalJSON(canary)
	testkit.NoErr(t, testkit.Err(client.CoreV1().ConfigMaps("fugue-system").Create(context.Background(), &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: canaryName(key), Namespace: "fugue-system"}, Data: map[string]string{"result.json": string(canaryRaw)}}, metav1.CreateOptions{})))
	candidate := guardianCandidateFixture(t, key, stableTarget, stableArtifact.TopDigest, []byte(stableData["forward.json"]), now)
	candidatePlan, err := declarativerelease.DecodePlan(bytes.NewReader(candidate["release-plan.json"]))
	mustNoErr(t, err)
	exactLKG, err := store.LoadStableLKG(context.Background(), key, candidatePlan.Releases[0])
	testkit.Requiref(t, !(err != nil || !bytes.Equal(exactLKG, bytes.TrimSpace([]byte(stableData["forward.json"])))), "exact stable LKG=%s err=%v", exactLKG, err)
	driftedRelease := candidatePlan.Releases[0]
	driftedRelease.ExpectedPreviousImageDigest = testDigest
	testkit.ErrContains(t, testkit.Err(store.LoadStableLKG(context.Background(), key, driftedRelease)), "does not match", "drifted predecessor was accepted")
	record, desired, err := store.PublishDesired(context.Background(), key, candidate)
	mustNoErr(t, err)
	testkit.Requiref(t, !(desired.RecordDigest != record.RecordDigest || desired.Generation != 2 || record.LKGRecordDigest != stableGuardian.RecordDigest), "record=%+v desired=%+v", record, desired)
	currentRecord, err := store.LoadRecord(context.Background(), key)
	testkit.Requiref(t, !(err != nil || currentRecord != stableGuardian), "public route canary was rebound from current LKG to an inactive candidate: record=%+v err=%v", currentRecord, err)
	created, err := client.CoreV1().ConfigMaps("fugue-system").Get(context.Background(), releaseRecordName(key, record.RecordDigest), metav1.GetOptions{})
	testkit.Requiref(t, !(err != nil || created.Immutable == nil || !*created.Immutable || created.Data["lkg-monitor-record-digest"] != stableRecord.RecordDigest), "immutable candidate=%+v err=%v", created, err)
	testkit.ErrContains(t, testkit.Err2(store.PublishDesired(context.Background(), key, candidate)), "not a healthy settled release", "unsettled successor was accepted")
	desiredMap, err := client.CoreV1().ConfigMaps("fugue-system").Get(context.Background(), desiredName(key), metav1.GetOptions{})
	mustNoErr(t, err)
	desiredMap.ResourceVersion = "20"
	testkit.NoErr(t, testkit.Err(client.CoreV1().ConfigMaps("fugue-system").Update(context.Background(), desiredMap, metav1.UpdateOptions{})))
	snapshot, err := store.Load(context.Background(), key)
	mustNoErr(t, err)
	testkit.Requiref(t, !(snapshot.Record.RecordDigest != record.RecordDigest || snapshot.LKGMonitorRecordDigest != stableRecord.RecordDigest), "candidate snapshot=%+v", snapshot)
	mustNoErr(t, store.SetDesiredToLKG(context.Background(), snapshot))
	rolledBack, err := client.CoreV1().ConfigMaps("fugue-system").Get(context.Background(), desiredName(key), metav1.GetOptions{})
	mustNoErr(t, err)
	var restored DesiredRelease
	testkit.Requiref(t, !(decodeStrict([]byte(rolledBack.Data["desired.json"]), &restored) != nil || restored.RecordDigest != stableGuardian.RecordDigest || restored.Generation != 3), "restored DesiredRelease=%+v", restored)
	restoredSnapshot, err := store.Load(context.Background(), key)
	mustNoErr(t, err)
	testkit.Requiref(t, !(restoredSnapshot.Record != stableGuardian || restoredSnapshot.CurrentRecordDigest != stableGuardian.RecordDigest || restoredSnapshot.LKGMonitorRecordDigest != stableRecord.RecordDigest), "restored snapshot=%+v", restoredSnapshot)
	// The next healthy observation must not overwrite the reason why this
	// generation failed, or turn the previous stable revision into a success.
	snapshot.failedOutcome = "failed-no-write"
	settled := ReleaseStatus{Component: key.Component, Group: key.Group, State: StateLKGStable,
		CurrentRecordDigest: restored.RecordDigest, TargetRecordDigest: restored.RecordDigest, LastSuccessfulLKG: restored.RecordDigest,
		Health: testHealth(HealthHealthy, HealthHealthy, HealthHealthy, now), Reason: ErrNodeWorkerGroupMode.Error(),
		RolloutReceiptDigest: testDigest, ObservedAt: now.Format(time.RFC3339Nano)}
	ctx := context.Background()
	mustNoErr(t, store.UpdateStatus(ctx, snapshot, testkit.Must(settled.Seal())(t)))
	settled.State, settled.Reason, settled.RolloutReceiptDigest = StateStable, "healthy", ""
	mustNoErr(t, store.UpdateStatus(ctx, restoredSnapshot, testkit.Must(settled.Seal())(t)))
	view := testkit.Must(store.Explain(ctx, key))(t)
	if view.Monitor == nil || *view.Monitor != stableGuardian || view.Status == nil || view.Status.State != StateStable ||
		view.Attempt.Outcome != "rejected" || view.Attempt.CommitState != "not_committed" || view.Attempt.Generation != desired.Generation ||
		view.Attempt.Revision != record.ConfigSHA || view.Attempt.Reason != ErrNodeWorkerGroupMode.Error() || !strings.Contains(view.Attempt.Next, "node-scoped") {
		t.Fatalf("wrong serving or candidate evidence: %+v", view)
	}
	observed, waitErr := store.WaitForTerminal(ctx, key, desired, time.Second)
	if got := DescribeAttempt(snapshot.Bundle, desired, observed, waitErr); waitErr == nil || got != view.Attempt {
		t.Fatalf("publisher and read-only diagnostic disagree: %+v %v", got, waitErr)
	}
	freshCandidate := guardianCandidateWithResourceVersion(t, candidate, "11")
	retriedRecord, retriedDesired, err := store.PublishDesired(context.Background(), key, freshCandidate)
	mustNoErr(t, err)
	testkit.Requiref(t, !(retriedRecord != record || retriedDesired.RecordDigest != record.RecordDigest || retriedDesired.Generation != 4), "retried record=%+v desired=%+v", retriedRecord, retriedDesired)
	executionMap, err := client.CoreV1().ConfigMaps("fugue-system").Get(context.Background(), executionSnapshotName(key, 4), metav1.GetOptions{})
	testkit.Requiref(t, !(err != nil || executionMap.Immutable == nil || !*executionMap.Immutable || executionMap.Data["record-digest"] != record.RecordDigest), "fresh execution snapshot=%+v err=%v", executionMap, err)
	retriedSnapshot := testkit.Must(store.Load(context.Background(), key))(t)
	if v := testkit.Must(store.Explain(ctx, key))(t); v.Attempt.Generation != retriedDesired.Generation || v.Attempt.Outcome != "unknown" || v.Attempt.Reason == view.Attempt.Reason {
		t.Fatalf("earlier failure leaked into a new execution: %+v", v.Attempt)
	}
	testkit.Requiref(t, !(retriedSnapshot.Bundle.Prepared.Prewrite.ResourceVersion != "11" || retriedSnapshot.Bundle.Prepared.PlanDigest == snapshot.Bundle.Prepared.PlanDigest), "fresh execution snapshot was not selected: %+v", retriedSnapshot.Bundle.Prepared)
	immutableTarget := testkit.Must(client.CoreV1().ConfigMaps("fugue-system").Get(context.Background(), releaseRecordName(key, record.RecordDigest), metav1.GetOptions{}))(t)
	var embedded declarativerelease.ExecutionPlan
	if err := decodeStrict([]byte(immutableTarget.Data["execution-plan.json"]), &embedded); err != nil || embedded.Prewrite.ResourceVersion != "10" {
		t.Fatalf("immutable target execution plan changed: %+v err=%v", embedded, err)
	}
	testkit.WantErr(t, store.SetDesiredToLKG(context.Background(), snapshot), "stale LKG CAS was accepted")
}

func TestDegradedPredecessorPublishRequiresExactStableBindings(t *testing.T) {
	now := time.Date(2026, 8, 15, 1, 0, 0, 0, time.UTC)
	key := Key{Component: "edge-control-de", Group: "de"}
	stableSHA, targetSHA := strings.Repeat("1", 40), strings.Repeat("2", 40)
	imageDigest := "sha256:" + strings.Repeat("d", 64)
	record := ReleaseRecord{Component: key.Component, Group: key.Group, ConfigSHA: stableSHA, ImageDigest: imageDigest, RecordDigest: testDigest}
	snapshot := Snapshot{Key: key, Record: record, Desired: DesiredRelease{Component: key.Component, Group: key.Group, RecordDigest: testDigest}, CurrentRecordDigest: testDigest, LastSuccessfulLKG: testDigest, Managed: true, Health: testHealth(HealthHealthy, HealthHealthy, HealthDegraded, now)}
	repository := "ghcr.io/example/edge-control"
	bundle := ExecutionBundle{
		Prepared: declarativerelease.ExecutionPlan{Component: key.Component, ConfigSHA: targetSHA, DegradedPredecessor: true, Forward: declarativerelease.TargetIdentity{ConfigSHA: targetSHA}, LKG: declarativerelease.TargetIdentity{Present: true, ConfigSHA: stableSHA, ManifestSHA: stableSHA, OCIRevision: stableSHA, ImageRef: repository + "@" + imageDigest}},
		Release:  declarativerelease.PlanRelease{ComponentID: key.Component, ExpectedPreviousPresent: true, ExpectedPreviousConfigSHA: stableSHA, ExpectedPreviousManifestSHA: stableSHA, ExpectedPreviousOCIRevision: stableSHA, ExpectedPreviousImageDigest: imageDigest, Artifact: declarativerelease.Artifact{Repository: repository}},
	}
	testkit.Require(t, !(!degradedPredecessorPublishEligible(snapshot, bundle) || !publishDesiredEligible(snapshot, bundle, record)), "exact degraded predecessor candidate was rejected")
	for name, mutate := range map[string]func(*Snapshot, *ExecutionBundle){
		"unmanaged":       func(value *Snapshot, _ *ExecutionBundle) { value.Managed = false },
		"unknown health":  func(value *Snapshot, _ *ExecutionBundle) { value.Health.Route.State = HealthUnknown },
		"desired drift":   func(value *Snapshot, _ *ExecutionBundle) { value.Desired.RecordDigest = otherDigest },
		"current drift":   func(value *Snapshot, _ *ExecutionBundle) { value.CurrentRecordDigest = otherDigest },
		"lkg drift":       func(value *Snapshot, _ *ExecutionBundle) { value.LastSuccessfulLKG = otherDigest },
		"component drift": func(_ *Snapshot, value *ExecutionBundle) { value.Prepared.Component = "other" },
		"forward drift":   func(_ *Snapshot, value *ExecutionBundle) { value.Prepared.Forward.ConfigSHA = stableSHA },
		"predecessor drift": func(_ *Snapshot, value *ExecutionBundle) {
			value.Release.ExpectedPreviousConfigSHA = strings.Repeat("3", 40)
		},
		"image drift": func(_ *Snapshot, value *ExecutionBundle) {
			value.Prepared.LKG.ImageRef = repository + "@" + otherDigest
		},
		"not degraded plan": func(_ *Snapshot, value *ExecutionBundle) { value.Prepared.DegradedPredecessor = false },
	} {
		t.Run(name, func(t *testing.T) {
			candidateSnapshot, candidateBundle := snapshot, bundle
			mutate(&candidateSnapshot, &candidateBundle)
			testkit.Require(t, !(degradedPredecessorPublishEligible(candidateSnapshot, candidateBundle) || publishDesiredEligible(candidateSnapshot, candidateBundle, record)), "drifted degraded predecessor candidate was accepted")
		})
	}
	fenced := snapshot
	fenced.Record = ReleaseRecord{Component: key.Component, Group: key.Group, RecordDigest: otherDigest}
	fenced.Desired.RecordDigest = otherDigest
	fenced.PreviousStatus = &ReleaseStatus{Component: key.Component, Group: key.Group, State: StateDegraded, CurrentRecordDigest: testDigest, TargetRecordDigest: otherDigest, LastSuccessfulLKG: testDigest, Fence: DependencyFence, Reason: "arbitrary"}
	bundle.Release.RetrySameLKG = true
	testkit.Require(t, !(!fencedDesiredReplacementEligible(fenced, bundle, record) || !publishDesiredEligible(fenced, bundle, record)), "exact fenced DesiredRelease replacement was rejected")
	for name, mutate := range map[string]func(*Snapshot, *ExecutionBundle){
		"not retry":       func(_ *Snapshot, value *ExecutionBundle) { value.Release.RetrySameLKG = false },
		"rollout receipt": func(value *Snapshot, _ *ExecutionBundle) { value.PreviousStatus.RolloutReceiptDigest = testDigest },
		"wrong state":     func(value *Snapshot, _ *ExecutionBundle) { value.PreviousStatus.State = StateRecoveryRequired },
		"current drift":   func(value *Snapshot, _ *ExecutionBundle) { value.CurrentRecordDigest = otherDigest },
		"target drift":    func(value *Snapshot, _ *ExecutionBundle) { value.PreviousStatus.TargetRecordDigest = testDigest },
	} {
		t.Run("fenced "+name, func(t *testing.T) {
			candidateSnapshot, candidateBundle := fenced, bundle
			previous := *fenced.PreviousStatus
			candidateSnapshot.PreviousStatus = &previous
			mutate(&candidateSnapshot, &candidateBundle)
			testkit.Require(t, !(fencedDesiredReplacementEligible(candidateSnapshot, candidateBundle, record) || publishDesiredEligible(candidateSnapshot, candidateBundle, record)), "unsafe fenced DesiredRelease replacement was accepted")
		})
	}
	localFenced := fenced
	failedImageDigest := "sha256:" + strings.Repeat("e", 64)
	bundle.Prepared.Forward.ImageRef = repository + "@" + failedImageDigest
	localFenced.Record = ReleaseRecord{Component: key.Component, Group: key.Group, ConfigSHA: targetSHA, ImageDigest: failedImageDigest, RecordDigest: otherDigest}
	localFenced.PreviousStatus = &ReleaseStatus{Component: key.Component, Group: key.Group, State: StateRecoveryRequired, CurrentRecordDigest: testDigest, TargetRecordDigest: otherDigest, LastSuccessfulLKG: testDigest, Fence: LocalFence, Reason: "arbitrary"}
	bundle.Release.RetrySameLKG = false
	bundle.Release.SupersedesFailedConfigSHA = targetSHA
	bundle.Prepared.Prewrite = declarativerelease.Observation{Present: true, ConfigSHA: targetSHA, ManifestSHA: targetSHA, OCIRevision: targetSHA, ImageRef: bundle.Prepared.Forward.ImageRef}
	testkit.Require(t, !(!fencedDesiredReplacementEligible(localFenced, bundle, record) || !publishDesiredEligible(localFenced, bundle, record)), "exact superseded local failure was rejected")
	legacyConfigBundle := bundle
	legacyConfigBundle.Prepared.Prewrite.ConfigSHA = strings.Repeat("3", 40)
	testkit.Require(t, !(!fencedDesiredReplacementEligible(localFenced, legacyConfigBundle, record) || !publishDesiredEligible(localFenced, legacyConfigBundle, record)), "CAS-bound legacy config annotation was rejected")
	for name, mutate := range map[string]func(*Snapshot, *ExecutionBundle){
		"not superseded": func(_ *Snapshot, value *ExecutionBundle) { value.Release.SupersedesFailedConfigSHA = "" },
		"wrong failed SHA": func(_ *Snapshot, value *ExecutionBundle) {
			value.Release.SupersedesFailedConfigSHA = strings.Repeat("3", 40)
		},
		"invalid prewrite CAS": func(_ *Snapshot, value *ExecutionBundle) { value.Prepared.Prewrite.ConfigSHA = "invalid" },
		"image drift": func(_ *Snapshot, value *ExecutionBundle) {
			value.Prepared.Prewrite.ImageRef = repository + "@" + otherDigest
		},
		"ordinary recovery": func(value *Snapshot, _ *ExecutionBundle) {
			value.PreviousStatus.Fence = ""
		},
	} {
		t.Run("local fenced "+name, func(t *testing.T) {
			candidateSnapshot, candidateBundle := localFenced, bundle
			previous := *localFenced.PreviousStatus
			candidateSnapshot.PreviousStatus = &previous
			mutate(&candidateSnapshot, &candidateBundle)
			testkit.Require(t, !(fencedDesiredReplacementEligible(candidateSnapshot, candidateBundle, record) || publishDesiredEligible(candidateSnapshot, candidateBundle, record)), "unsafe local failed DesiredRelease replacement was accepted")
		})
	}
	runtimeDrifted := localFenced
	runtimeDrifted.Record.LKGRecordDigest = record.RecordDigest
	runtimeDrifted.Health = testHealth(HealthDegraded, HealthHealthy, HealthHealthy, now)
	runtimeBundle := bundle
	runtimeBundle.Prepared.DegradedRoute = true
	runtimeBundle.Release.Transition = &declarativerelease.Transition{Type: "edge-group-ab", EdgeGroupAB: &declarativerelease.EdgeGroupABTransition{GroupID: "edge-group-country-us"}}
	runtimeBundle.Release.Workload = declarativerelease.Workload{APIVersion: "apps/v1", Kind: "DaemonSet", Namespace: "fugue-system", Name: "edge-front", FieldManager: "edge-worker-us-declarative"}
	runtimeBundle.Prepared.Prewrite = declarativerelease.Observation{
		Present: true, Primary: declarativerelease.ResourceIdentity{APIVersion: "apps/v1", Kind: "DaemonSet", Namespace: "fugue-system", Name: "edge-front"},
		UID: "edge-front-uid", ResourceVersion: "91", Generation: 24,
		ImageRef: repository + "@sha256:" + strings.Repeat("6", 64), ConfigSHA: strings.Repeat("5", 40),
		ManifestSHA: strings.Repeat("5", 40), OCIRevision: strings.Repeat("5", 40), TemplateDigest: testDigest,
		FieldManagers: []string{"edge-worker-us-declarative"}, Resources: []declarativerelease.ResourceObservation{{Identity: declarativerelease.ResourceIdentity{APIVersion: "apps/v1", Kind: "DaemonSet", Namespace: "fugue-system", Name: "edge-front"}, Present: true, UID: "edge-front-uid", ResourceVersion: "91", Generation: 24, ObjectDigest: testDigest, FieldManagers: []string{"edge-worker-us-declarative"}}},
	}
	testkit.Require(t, !(!runtimeDriftedDesiredEdgeRecoveryEligible(runtimeDrifted, runtimeBundle, record) || !publishDesiredEligible(runtimeDrifted, runtimeBundle, record)), "exact edge runtime-drift recovery was rejected")
	historicalAlias := runtimeDrifted
	historicalAlias.Record.LKGRecordDigest = otherDigest
	testkit.Require(t, !(runtimeDriftedDesiredEdgeRecoveryEligible(historicalAlias, runtimeBundle, record) || !runtimeDriftedDesiredEdgeRecoveryEligibleWithStableBinding(historicalAlias, runtimeBundle, record, true)), "historical LKG alias bypassed or failed its explicit stable binding")
	for name, mutate := range map[string]func(*Snapshot, *ExecutionBundle){
		"not edge A/B":   func(_ *Snapshot, value *ExecutionBundle) { value.Release.Transition = nil },
		"route degraded": func(value *Snapshot, _ *ExecutionBundle) { value.Health.Route.State = HealthDegraded },
		"supersede drift": func(_ *Snapshot, value *ExecutionBundle) {
			value.Release.SupersedesFailedConfigSHA = strings.Repeat("6", 40)
		},
		"prewrite CAS invalid": func(_ *Snapshot, value *ExecutionBundle) { value.Prepared.Prewrite.ResourceVersion = "" },
	} {
		t.Run("runtime drift "+name, func(t *testing.T) {
			candidateSnapshot, candidateBundle := runtimeDrifted, runtimeBundle
			previous := *runtimeDrifted.PreviousStatus
			candidateSnapshot.PreviousStatus = &previous
			mutate(&candidateSnapshot, &candidateBundle)
			testkit.Require(t, !runtimeDriftedDesiredEdgeRecoveryEligible(candidateSnapshot, candidateBundle, record), "unsafe edge runtime-drift recovery was accepted")
		})
	}
	failedDesired := snapshot
	failedDesired.Record = ReleaseRecord{Component: key.Component, Group: key.Group, ConfigSHA: targetSHA, ImageDigest: failedImageDigest, LKGRecordDigest: testDigest, RecordDigest: otherDigest}
	failedDesired.Desired.RecordDigest = otherDigest
	failedDesired.PreviousStatus = &ReleaseStatus{Component: key.Component, Group: key.Group, State: StateRecoveryRequired, CurrentRecordDigest: testDigest, TargetRecordDigest: otherDigest, LastSuccessfulLKG: testDigest, Fence: LKGUnproven, Reason: "arbitrary", RolloutReceiptDigest: testDigest}
	successor := bundle
	successor.Prepared.ConfigSHA = strings.Repeat("4", 40)
	successor.Prepared.Forward.ConfigSHA = successor.Prepared.ConfigSHA
	successor.Prepared.Forward.ImageRef = repository + "@sha256:" + strings.Repeat("f", 64)
	successor.Release.RetrySameLKG = false
	successor.Release.SupersedesFailedConfigSHA = targetSHA
	testkit.Require(t, !(!failedDesiredReplacementEligible(failedDesired, successor, record) || !publishDesiredEligible(failedDesired, successor, record)), "exact failed DesiredRelease successor was rejected")
	for name, mutate := range map[string]func(*Snapshot, *ExecutionBundle){
		"missing rollout receipt":   func(value *Snapshot, _ *ExecutionBundle) { value.PreviousStatus.RolloutReceiptDigest = "" },
		"rollback receipt":          func(value *Snapshot, _ *ExecutionBundle) { value.PreviousStatus.RollbackReceiptDigest = testDigest },
		"wrong state":               func(value *Snapshot, _ *ExecutionBundle) { value.PreviousStatus.State = StateDegraded },
		"missing recovery evidence": func(value *Snapshot, _ *ExecutionBundle) { value.PreviousStatus.Fence = "" },
		"wrong failed SHA": func(_ *Snapshot, value *ExecutionBundle) {
			value.Release.SupersedesFailedConfigSHA = strings.Repeat("5", 40)
		},
		"failed LKG drift":  func(value *Snapshot, _ *ExecutionBundle) { value.Record.LKGRecordDigest = otherDigest },
		"target drift":      func(value *Snapshot, _ *ExecutionBundle) { value.PreviousStatus.TargetRecordDigest = testDigest },
		"current drift":     func(value *Snapshot, _ *ExecutionBundle) { value.CurrentRecordDigest = otherDigest },
		"desired drift":     func(value *Snapshot, _ *ExecutionBundle) { value.Desired.RecordDigest = testDigest },
		"not degraded plan": func(_ *Snapshot, value *ExecutionBundle) { value.Prepared.DegradedPredecessor = false },
		"predecessor drift": func(_ *Snapshot, value *ExecutionBundle) {
			value.Release.ExpectedPreviousConfigSHA = strings.Repeat("5", 40)
		},
	} {
		t.Run("failed desired "+name, func(t *testing.T) {
			candidateSnapshot, candidateBundle := failedDesired, successor
			previous := *failedDesired.PreviousStatus
			candidateSnapshot.PreviousStatus = &previous
			mutate(&candidateSnapshot, &candidateBundle)
			testkit.Require(t, !(failedDesiredReplacementEligible(candidateSnapshot, candidateBundle, record) || publishDesiredEligible(candidateSnapshot, candidateBundle, record)), "unsafe failed DesiredRelease successor was accepted")
		})
	}
	healthy := snapshot
	healthy.Managed = false
	healthy.Health = testHealth(HealthHealthy, HealthHealthy, HealthHealthy, now)
	testkit.Require(t, publishDesiredEligible(healthy, ExecutionBundle{}, record), "ordinary healthy settled release was rejected")
}

func TestHistoricalLKGRecordAliasRequiresImmutableCanonicalTarget(t *testing.T) {
	now := time.Date(2026, 8, 25, 13, 30, 0, 0, time.UTC)
	key := Key{Component: "edge-control-de", Group: "de"}
	stableData, _, stableArtifact, stableTarget := guardianStableFixture(t, key, now)
	candidate := guardianCandidateFixture(t, key, stableTarget, stableArtifact.TopDigest, []byte(stableData["forward.json"]), now)
	bundle, err := DecodeExecutionBundle(candidate, key)
	mustNoErr(t, err)
	historical, err := bundle.ReleaseRecord(key, testDigest)
	mustNoErr(t, err)
	stableAlias, err := bundle.ReleaseRecord(key, otherDigest)
	testkit.Requiref(t, !(err != nil || stableAlias.RecordDigest == historical.RecordDigest), "stable alias=%+v historical=%+v err=%v", stableAlias, historical, err)
	data := make(map[string]string, len(candidate)+2)
	for name, raw := range candidate {
		data[name] = string(raw)
	}
	historicalRaw, _ := declarativerelease.CanonicalJSON(historical)
	data["guardian-record.json"] = string(historicalRaw)
	data["lkg-monitor-record-digest"] = testDigest
	immutable := true
	value := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: releaseRecordName(key, historical.RecordDigest), Namespace: "fugue-system", Labels: guardianLabels(key)}, Immutable: &immutable, Data: data}
	client := kubernetesfake.NewSimpleClientset(value)
	store, err := NewKubeStore(client, []TargetConfig{{Key: key, Namespace: "fugue-system", MonitorComponent: key.Component, DependencyService: "fugue-fugue"}})
	mustNoErr(t, err)
	target := store.targets[key]
	if equivalent, err := store.immutableHistoricalLKGRecordAliasesStable(context.Background(), target, historical.RecordDigest, stableAlias); err != nil || !equivalent {
		t.Fatalf("canonical immutable historical alias equivalent=%t err=%v", equivalent, err)
	}
	drifted := stableAlias
	drifted.ImageDigest = otherDigest
	if equivalent, err := store.immutableHistoricalLKGRecordAliasesStable(context.Background(), target, historical.RecordDigest, drifted); err != nil || equivalent {
		t.Fatalf("target drift equivalent=%t err=%v", equivalent, err)
	}
	stored, err := client.CoreV1().ConfigMaps("fugue-system").Get(context.Background(), value.Name, metav1.GetOptions{})
	mustNoErr(t, err)
	stored = stored.DeepCopy()
	stored.Data["execution-plan.json"] = `{}`
	if stored, err = client.CoreV1().ConfigMaps("fugue-system").Update(context.Background(), stored, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if equivalent, err := store.immutableHistoricalLKGRecordAliasesStable(context.Background(), target, historical.RecordDigest, stableAlias); err != nil || equivalent {
		t.Fatalf("invalid historical bundle equivalent=%t err=%v", equivalent, err)
	}
	stored.Data["execution-plan.json"] = data["execution-plan.json"]
	stored.Immutable = nil
	testkit.NoErr(t, testkit.Err(client.CoreV1().ConfigMaps("fugue-system").Update(context.Background(), stored, metav1.UpdateOptions{})))
	if equivalent, err := store.immutableHistoricalLKGRecordAliasesStable(context.Background(), target, historical.RecordDigest, stableAlias); err != nil || equivalent {
		t.Fatalf("mutable historical alias equivalent=%t err=%v", equivalent, err)
	}
}

func TestAdoptCurrentStableUsesMonitorAndDesiredResourceVersionCAS(t *testing.T) {
	now := time.Date(2026, 8, 26, 8, 0, 0, 0, time.UTC)
	key := Key{Component: "edge-control-de", Group: "de"}
	stableData, _, _, _ := guardianStableFixture(t, key, now)
	stable, monitor, err := canonicalStableReleaseRecord(key, stableData)
	mustNoErr(t, err)
	immutable := true
	state := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "fugue-release-monitor-edge-control-de", Namespace: "fugue-system", UID: types.UID("state-uid"), ResourceVersion: "10"}, Data: map[string]string{"recordName": monitorRecordNameFromDigest(key.Component, monitor.RecordDigest), "state.json": `{}`}}
	recordMap := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: monitorRecordNameFromDigest(key.Component, monitor.RecordDigest), Namespace: "fugue-system"}, Immutable: &immutable, Data: stableData}
	expected := DesiredRelease{APIVersion: APIVersion, Kind: DesiredReleaseKind, Component: key.Component, Group: key.Group, RecordDigest: otherDigest, Generation: 7}
	expectedRaw, _ := declarativerelease.CanonicalJSON(expected)
	desiredMap := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: desiredName(key), Namespace: "fugue-system", ResourceVersion: "20"}, Data: map[string]string{"desired.json": string(expectedRaw)}}
	client := kubernetesfake.NewSimpleClientset(state, recordMap, desiredMap)
	store, err := NewKubeStore(client, []TargetConfig{{Key: key, Namespace: "fugue-system", MonitorComponent: key.Component, DependencyService: "fugue-fugue"}})
	mustNoErr(t, err)
	next, err := store.AdoptCurrentStable(context.Background(), key, expected, "20", stable, monitor.RecordDigest)
	testkit.Requiref(t, !(err != nil || next.RecordDigest != stable.RecordDigest || next.Generation != 8), "adopted=%+v err=%v", next, err)
	stored := testkit.Must(client.CoreV1().ConfigMaps("fugue-system").Get(context.Background(), desiredName(key), metav1.GetOptions{}))(t)
	var observed DesiredRelease
	if err := decodeStrict([]byte(stored.Data["desired.json"]), &observed); err != nil || observed != next {
		t.Fatalf("stored desired=%+v err=%v", observed, err)
	}
	testkit.ErrContains(t, testkit.Err(store.AdoptCurrentStable(context.Background(), key, expected, "20", stable, monitor.RecordDigest)), "changed", "stale adoption CAS was accepted")
}

func TestEdgeRouteRecoveryPublishAllowsExactDegradedPredecessor(t *testing.T) {
	now := time.Date(2026, 8, 15, 2, 0, 0, 0, time.UTC)
	key := Key{Component: "edge-worker-de", Group: "de"}
	stableSHA, targetSHA := strings.Repeat("1", 40), strings.Repeat("2", 40)
	record := ReleaseRecord{Component: key.Component, Group: key.Group, ConfigSHA: targetSHA, ImageDigest: "sha256:" + strings.Repeat("d", 64), LKGRecordDigest: testDigest, RecordDigest: otherDigest}
	snapshot := Snapshot{Key: key, Record: record, Desired: DesiredRelease{Component: key.Component, Group: key.Group, RecordDigest: otherDigest}, CurrentRecordDigest: testDigest, LastSuccessfulLKG: testDigest, Managed: true, Health: testHealth(HealthDegraded, HealthHealthy, HealthDegraded, now)}
	snapshot.Record.ConfigSHA = stableSHA
	bundle := ExecutionBundle{
		Prepared: declarativerelease.ExecutionPlan{Component: key.Component, ConfigSHA: targetSHA, DegradedPredecessor: true, DegradedRoute: true},
		Release:  declarativerelease.PlanRelease{ComponentID: key.Component, SupersedesFailedConfigSHA: stableSHA, Transition: &declarativerelease.Transition{Type: "edge-group-ab", EdgeGroupAB: &declarativerelease.EdgeGroupABTransition{GroupID: "edge-group-country-de"}}},
	}
	testkit.Require(t, !(!degradedEdgeRouteRecoveryEligible(snapshot, bundle) || !publishDesiredEligible(snapshot, bundle, record)), "exact degraded edge route recovery candidate was rejected")
	for name, mutate := range map[string]func(*Snapshot, *ExecutionBundle){
		"unknown local health":      func(value *Snapshot, _ *ExecutionBundle) { value.Health.Local.State = HealthUnknown },
		"unknown dependency health": func(value *Snapshot, _ *ExecutionBundle) { value.Health.Dependency.State = HealthUnknown },
		"unknown route health": func(value *Snapshot, candidate *ExecutionBundle) {
			value.Health.Route.State = HealthUnknown
			candidate.Prepared.DegradedRoute = false
		},
		"missing transition": func(_ *Snapshot, value *ExecutionBundle) { value.Release.Transition = nil },
		"ordinary candidate": func(_ *Snapshot, value *ExecutionBundle) { value.Release.SupersedesFailedConfigSHA = "" },
		"current drift":      func(value *Snapshot, _ *ExecutionBundle) { value.CurrentRecordDigest = otherDigest },
	} {
		t.Run(name, func(t *testing.T) {
			candidateSnapshot, candidateBundle := snapshot, bundle
			mutate(&candidateSnapshot, &candidateBundle)
			testkit.Require(t, !(degradedEdgeRouteRecoveryEligible(candidateSnapshot, candidateBundle) || publishDesiredEligible(candidateSnapshot, candidateBundle, record)), "unsafe degraded edge route recovery candidate was accepted")
		})
	}
}

func TestEdgeControlRouteRecoveryPublishAllowsHealthyLocalDegradedRoute(t *testing.T) {
	now := time.Date(2026, 8, 15, 3, 0, 0, 0, time.UTC)
	key := Key{Component: "edge-control-de", Group: "de"}
	stableSHA, targetSHA := strings.Repeat("1", 40), strings.Repeat("2", 40)
	snapshot := Snapshot{
		Key:                 key,
		Record:              ReleaseRecord{Component: key.Component, Group: key.Group, ConfigSHA: stableSHA, LKGRecordDigest: testDigest, RecordDigest: otherDigest},
		Desired:             DesiredRelease{Component: key.Component, Group: key.Group, RecordDigest: otherDigest},
		CurrentRecordDigest: testDigest, LastSuccessfulLKG: testDigest, Managed: true,
		Health: testHealth(HealthHealthy, HealthHealthy, HealthDegraded, now),
	}
	bundle := ExecutionBundle{Prepared: declarativerelease.ExecutionPlan{Component: key.Component, ConfigSHA: targetSHA, DegradedPredecessor: true, DegradedRoute: true}, Release: declarativerelease.PlanRelease{ComponentID: key.Component, SupersedesFailedConfigSHA: stableSHA}}
	testkit.Require(t, !(!degradedEdgeRouteRecoveryEligible(snapshot, bundle) || !publishDesiredEligible(snapshot, bundle, snapshot.Record)), "exact edge-control route recovery candidate was rejected")
	for name, mutate := range map[string]func(*Snapshot, *ExecutionBundle){
		"worker component": func(value *Snapshot, _ *ExecutionBundle) { value.Key.Component = "api" },
		"worker transition": func(_ *Snapshot, value *ExecutionBundle) {
			value.Release.Transition = &declarativerelease.Transition{Type: "edge-group-ab", EdgeGroupAB: &declarativerelease.EdgeGroupABTransition{GroupID: "edge-group-country-de"}}
		},
		"unknown local":      func(value *Snapshot, _ *ExecutionBundle) { value.Health.Local.State = HealthUnknown },
		"unknown dependency": func(value *Snapshot, _ *ExecutionBundle) { value.Health.Dependency.State = HealthUnknown },
	} {
		t.Run(name, func(t *testing.T) {
			candidateSnapshot, candidateBundle := snapshot, bundle
			mutate(&candidateSnapshot, &candidateBundle)
			testkit.Require(t, !degradedEdgeRouteRecoveryEligible(candidateSnapshot, candidateBundle), "unsafe edge-control route recovery candidate was accepted")
		})
	}
}

func guardianCandidateWithResourceVersion(t *testing.T, candidate map[string][]byte, resourceVersion string) map[string][]byte {
	t.Helper()
	result := make(map[string][]byte, len(candidate))
	for name, value := range candidate {
		result[name] = append([]byte(nil), value...)
	}
	var prepared declarativerelease.ExecutionPlan
	mustNoErr(t, decodeStrict(result["execution-plan.json"], &prepared))
	prepared.Prewrite.ResourceVersion = resourceVersion
	for index := range prepared.Prewrite.Resources {
		prepared.Prewrite.Resources[index].ResourceVersion = resourceVersion
	}
	prepared.PlanDigest = ""
	raw := testkit.Must(declarativerelease.CanonicalJSON(prepared))(t)
	prepared.PlanDigest = digest(raw)
	result["execution-plan.json"] = testkit.Must(declarativerelease.CanonicalJSON(prepared))(t)
	return result
}

func TestWaitForTerminalRecognizesSuccessAndExactLKGCompensation(t *testing.T) {
	now := time.Date(2026, 8, 10, 21, 0, 0, 0, time.UTC)
	key := Key{Component: "edge-control-de", Group: "de"}
	candidate := DesiredRelease{APIVersion: APIVersion, Kind: DesiredReleaseKind, Component: key.Component, Group: key.Group, RecordDigest: testDigest, Generation: 2}
	health := HealthSnapshot{Local: LayerHealth{State: HealthHealthy, EvidenceDigest: testDigest, ObservedAt: now.Format(time.RFC3339Nano)}, Dependency: LayerHealth{State: HealthHealthy, EvidenceDigest: testDigest, ObservedAt: now.Format(time.RFC3339Nano)}, Route: LayerHealth{State: HealthHealthy, EvidenceDigest: testDigest, ObservedAt: now.Format(time.RFC3339Nano)}}
	degradedRouteHealth := health
	degradedRouteHealth.Route.State = HealthDegraded
	for _, test := range []struct {
		name       string
		status     ReleaseStatus
		desired    DesiredRelease
		wantErr    bool
		wantReason string
	}{
		{name: "stable target", status: ReleaseStatus{Component: key.Component, Group: key.Group, State: StateStable, CurrentRecordDigest: testDigest, TargetRecordDigest: testDigest, LastSuccessfulLKG: testDigest, Health: health, Reason: "forward verified", ObservedAt: now.Format(time.RFC3339Nano)}, desired: candidate},
		{name: "stable but predecessor is still LKG", status: ReleaseStatus{Component: key.Component, Group: key.Group, State: StateStable, CurrentRecordDigest: testDigest, TargetRecordDigest: testDigest, LastSuccessfulLKG: otherDigest, Health: health, Reason: "forward verified", ObservedAt: now.Format(time.RFC3339Nano)}, desired: candidate, wantErr: true, wantReason: "last known good"},
		{name: "accepted target with preserved route degradation", status: ReleaseStatus{Component: key.Component, Group: key.Group, State: StateDegraded, CurrentRecordDigest: testDigest, TargetRecordDigest: testDigest, LastSuccessfulLKG: testDigest, Health: degradedRouteHealth, Reason: "independent route canary is degraded", ObservedAt: now.Format(time.RFC3339Nano)}, desired: candidate},
		{
			name:    "known LKG compensation",
			status:  ReleaseStatus{Component: key.Component, Group: key.Group, State: StateLKGStable, CurrentRecordDigest: otherDigest, TargetRecordDigest: otherDigest, LastSuccessfulLKG: otherDigest, Health: health, Reason: "forward compensated", RolloutReceiptDigest: testDigest, ObservedAt: now.Format(time.RFC3339Nano)},
			desired: DesiredRelease{APIVersion: APIVersion, Kind: DesiredReleaseKind, Component: key.Component, Group: key.Group, RecordDigest: otherDigest, Generation: 3},
			wantErr: true, wantReason: "restored its LKG",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			sealed := testkit.Must(test.status.Seal())(t)
			statusRaw, _ := declarativerelease.CanonicalJSON(sealed)
			desiredRaw, _ := declarativerelease.CanonicalJSON(test.desired)
			client := kubernetesfake.NewSimpleClientset(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: statusName(key), Namespace: "fugue-system"}, Data: map[string]string{"status.json": string(statusRaw)}}, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: desiredName(key), Namespace: "fugue-system"}, Data: map[string]string{"desired.json": string(desiredRaw)}})
			store := testkit.Must(NewKubeStore(client, []TargetConfig{{Key: key, Namespace: "fugue-system", MonitorComponent: key.Component, DependencyService: "fugue-fugue"}}))(t)
			store.now = func() time.Time { return now }
			got, waitErr := store.WaitForTerminal(context.Background(), key, candidate, time.Second)
			if test.wantErr {
				testkit.Requiref(t, !(waitErr == nil || !strings.Contains(waitErr.Error(), test.wantReason) || got.StatusDigest != sealed.StatusDigest), "status=%+v err=%v", got, waitErr)
			} else if waitErr != nil || got.StatusDigest != sealed.StatusDigest {
				t.Fatalf("status=%+v err=%v", got, waitErr)
			}
		})
	}
}

func TestWaitForTerminalDoesNotTreatInterruptedDeploymentAsSuccess(t *testing.T) {
	now := time.Now().UTC()
	s := interruptedDeploymentSnapshot(t, now)
	s.PreviousStatus.ObservedAt = now.Format(time.RFC3339Nano)
	interrupted, err := s.PreviousStatus.Seal()
	mustNoErr(t, err)
	raw, err := declarativerelease.CanonicalJSON(interrupted)
	mustNoErr(t, err)
	const namespace = "fugue-system"
	client := kubernetesfake.NewSimpleClientset(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: statusName(s.Key), Namespace: namespace}, Data: map[string]string{"status.json": string(raw), decisionKey: testkit.Must(interrupted.decisionData())(t)}})
	store, err := NewKubeStore(client, []TargetConfig{{Key: s.Key, Namespace: namespace, MonitorComponent: s.Key.Component, DependencyService: "test-service"}})
	mustNoErr(t, err)
	store.now = func() time.Time { return now }
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	got, err := store.WaitForTerminal(ctx, s.Key, s.Desired, time.Second)
	testkit.Requiref(t, !(got.StatusDigest != interrupted.StatusDigest || err == nil || !strings.Contains(err.Error(), "before the deadline")), "interrupted rollout did not remain pending until the deadline: %s %v", got.State, err)
}

func TestDegradedRouteTargetTerminalRequiresExactAcceptedTarget(t *testing.T) {
	key := Key{Component: "edge-control-de", Group: "de"}
	expected := DesiredRelease{APIVersion: APIVersion, Kind: DesiredReleaseKind, Component: key.Component, Group: key.Group, RecordDigest: testDigest, Generation: 2}
	status := ReleaseStatus{Component: key.Component, Group: key.Group, State: StateDegraded, CurrentRecordDigest: testDigest, TargetRecordDigest: testDigest, LastSuccessfulLKG: testDigest, Health: HealthSnapshot{Local: LayerHealth{State: HealthHealthy}, Dependency: LayerHealth{State: HealthHealthy}, Route: LayerHealth{State: HealthDegraded}}}
	testkit.Require(t, degradedRouteTargetTerminal(status, expected), "exact accepted target with preserved route degradation was not terminal")
	for name, mutate := range map[string]func(*ReleaseStatus){
		"current":    func(value *ReleaseStatus) { value.CurrentRecordDigest = otherDigest },
		"target":     func(value *ReleaseStatus) { value.TargetRecordDigest = otherDigest },
		"lkg":        func(value *ReleaseStatus) { value.LastSuccessfulLKG = otherDigest },
		"local":      func(value *ReleaseStatus) { value.Health.Local.State = HealthDegraded },
		"dependency": func(value *ReleaseStatus) { value.Health.Dependency.State = HealthDegraded },
		"route":      func(value *ReleaseStatus) { value.Health.Route.State = HealthHealthy },
	} {
		t.Run(name, func(t *testing.T) {
			candidate := status
			mutate(&candidate)
			testkit.Requiref(t, !degradedRouteTargetTerminal(candidate, expected), "non-exact degraded target was accepted: %+v", candidate)
		})
	}
}

func guardianStableFixture(t *testing.T, key Key, now time.Time) (map[string]string, declarativerelease.MonitorRecord, declarativerelease.ArtifactReceipt, declarativerelease.TargetIdentity) {
	t.Helper()
	baseSHA, stableSHA := strings.Repeat("0", 40), strings.Repeat("1", 40)
	baseDigest, stableDigest := "sha256:"+strings.Repeat("a", 64), "sha256:"+strings.Repeat("b", 64)
	release := guardianPlanRelease(key, stableSHA, baseSHA, baseDigest, nil)
	plan := guardianPlan(t, baseSHA, stableSHA, release)
	artifact := guardianArtifact(t, plan, stableDigest)
	forward, lkg := guardianManifests(t, plan, artifact)
	stableTarget := declarativerelease.TargetIdentity{Present: true, ImageRef: artifact.ImmutableRef, ConfigSHA: stableSHA, ManifestSHA: stableSHA, OCIRevision: stableSHA, ManifestDigest: digest(forward)}
	lkgTarget := declarativerelease.TargetIdentity{Present: true, ImageRef: "ghcr.io/example/edge-control@" + baseDigest, ConfigSHA: baseSHA, ManifestSHA: baseSHA, OCIRevision: baseSHA, ManifestDigest: digest(lkg)}
	prepared := guardianPrepared(t, plan, release, artifact, stableTarget, lkgTarget, now)
	terminal := declarativerelease.ExecutionResult{APIVersion: declarativerelease.ExecutionPlanAPIVersion, Kind: declarativerelease.ExecutionResultKind, Component: key.Component, ConfigSHA: stableSHA, ExecutionPlanDigest: prepared.PlanDigest, Status: "verified", Reason: "forward-verified", ForwardApplyCount: 1, Final: guardianObservation(stableTarget)}
	terminalRaw, _ := declarativerelease.CanonicalJSON(terminal)
	terminal.ReceiptDigest = digest(terminalRaw)
	monitor := testkit.Must(declarativerelease.NewMonitorRecord(plan, artifact, prepared, terminal, forward, lkg))(t)
	data := map[string]string{}
	for name, value := range map[string]any{"release-plan.json": plan, "artifact-receipt.json": artifact, "execution-plan.json": prepared, "record.json": monitor, "terminal-result.json": terminal} {
		raw, _ := declarativerelease.CanonicalJSON(value)
		data[name] = string(raw)
	}
	data["forward.json"], data["lkg.json"] = string(forward), string(lkg)
	return data, monitor, artifact, stableTarget
}

func guardianCandidateFixture(t *testing.T, key Key, stable declarativerelease.TargetIdentity, stableDigest string, stableManifest []byte, now time.Time) map[string][]byte {
	t.Helper()
	targetSHA, targetDigest := strings.Repeat("2", 40), "sha256:"+strings.Repeat("c", 64)
	delivery := &declarativerelease.Delivery{Writer: "guardian", Group: key.Group, DependencyService: "fugue-fugue"}
	release := guardianPlanRelease(key, targetSHA, stable.ConfigSHA, stableDigest, delivery)
	plan := guardianPlan(t, stable.ConfigSHA, targetSHA, release)
	artifact := guardianArtifact(t, plan, targetDigest)
	forward, _ := guardianManifests(t, plan, artifact)
	lkg := append([]byte(nil), stableManifest...)
	if digest(lkg) != stable.ManifestDigest {
		t.Fatalf("stable monitor manifest digest mismatch: got=%s want=%s", digest(lkg), stable.ManifestDigest)
	}
	target := declarativerelease.TargetIdentity{Present: true, ImageRef: artifact.ImmutableRef, ConfigSHA: targetSHA, ManifestSHA: targetSHA, OCIRevision: targetSHA, ManifestDigest: digest(forward)}
	prepared := guardianPrepared(t, plan, release, artifact, target, stable, now)
	mustNoErr(t, prepared.Validate(plan, forward, lkg))
	files := map[string][]byte{"forward.json": forward, "lkg.json": lkg}
	for name, value := range map[string]any{"release-plan.json": plan, "artifact-receipt.json": artifact, "execution-plan.json": prepared} {
		raw, _ := declarativerelease.CanonicalJSON(value)
		files[name] = raw
	}
	return files
}

func guardianPlanRelease(key Key, headSHA, previousSHA, previousDigest string, delivery *declarativerelease.Delivery) declarativerelease.PlanRelease {
	return declarativerelease.PlanRelease{
		ComponentID: key.Component, ChangedPaths: []string{"cmd/fugue-edge-control/main.go", "deploy/releases/edge-control-de/intent.json"},
		IntentPath: "deploy/releases/edge-control-de/intent.json", IntentDigest: "sha256:" + strings.Repeat("3", 64), IntentGeneration: 2,
		ExpectedPreviousPresent: true, ExpectedPreviousConfigSHA: previousSHA, ExpectedPreviousManifestSHA: previousSHA,
		ExpectedPreviousOCIRevision: previousSHA, ExpectedPreviousImageDigest: previousDigest,
		ManifestPath: "internal/edgecontrol/component/resources.authority.de.json", Delivery: delivery,
		Artifact: declarativerelease.Artifact{Repository: "ghcr.io/example/edge-control", Dockerfile: "Dockerfile.edge-control", Context: ".", BuildPackage: "./cmd/fugue-edge-control"},
		Workload: declarativerelease.Workload{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "fugue-system", Name: "edge-control-de", Container: "edge-control", FieldManager: "edge-control-de-declarative", Replicas: 1, RolloutMode: "recreate"},
		Health:   []declarativerelease.HealthProbe{{Type: "deployment", Name: "edge-control-de"}}, Concurrency: "fugue-production-edge-control-de",
	}
}

func guardianPlan(t *testing.T, baseSHA, headSHA string, release declarativerelease.PlanRelease) declarativerelease.Plan {
	t.Helper()
	plan := declarativerelease.Plan{APIVersion: declarativerelease.IntentAPIVersion, Kind: "ProductionReleasePlan", BaseSHA: baseSHA, HeadSHA: headSHA, Releases: []declarativerelease.PlanRelease{release}}
	raw, _ := declarativerelease.CanonicalJSON(plan)
	plan.PlanDigest = digest(raw)
	return plan
}

func guardianArtifact(t *testing.T, plan declarativerelease.Plan, topDigest string) declarativerelease.ArtifactReceipt {
	t.Helper()
	receipt := testkit.Must(declarativerelease.MaterializeArtifactReceipt(plan, plan.Releases[0].ComponentID, declarativerelease.RegistryVerification{Image: "ghcr.io/example/edge-control@" + topDigest, IndexDigest: topDigest, ManifestDigest: "sha256:" + strings.Repeat("4", 64), ConfigDigest: "sha256:" + strings.Repeat("5", 64), OCIRevision: plan.HeadSHA, Platform: "linux/amd64", Verification: "registry_manifest_config_and_layer_get", BlobCount: 2, LayerProbeCount: 1, RequestCount: 4, TotalLayerBytes: 10}))(t)
	return receipt
}

func guardianManifests(t *testing.T, plan declarativerelease.Plan, artifact declarativerelease.ArtifactReceipt) ([]byte, []byte) {
	t.Helper()
	manifest := []byte(`{"apiVersion":"release.fugue.dev/v2","items":[{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"edge-control-de","namespace":"fugue-system"},"spec":{"replicas":1,"strategy":{"type":"Recreate"},"template":{"metadata":{},"spec":{"containers":[{"image":"ghcr.io/example/edge-control:old","name":"edge-control"}]}}}}],"kind":"ComponentResourceSet"}`)
	rendered := testkit.Must(declarativerelease.RenderManifests(plan, plan.Releases[0].ComponentID, artifact, bytes.NewReader(manifest), bytes.NewReader(manifest)))(t)
	return rendered.Forward, rendered.LKG
}

func guardianPrepared(t *testing.T, plan declarativerelease.Plan, release declarativerelease.PlanRelease, artifact declarativerelease.ArtifactReceipt, forward, lkg declarativerelease.TargetIdentity, now time.Time) declarativerelease.ExecutionPlan {
	t.Helper()
	prepared := declarativerelease.ExecutionPlan{
		APIVersion: declarativerelease.ExecutionPlanAPIVersion, Kind: declarativerelease.ExecutionPlanKind,
		Component: release.ComponentID, ConfigSHA: plan.HeadSHA, ReleasePlanDigest: plan.PlanDigest, IntentDigest: release.IntentDigest,
		ArtifactDigest: artifact.ReceiptDigest, Forward: forward, LKG: lkg, Prewrite: guardianObservation(lkg), PreparedAt: now.Format(time.RFC3339Nano),
	}
	raw, _ := declarativerelease.CanonicalJSON(prepared)
	prepared.PlanDigest = digest(raw)
	return prepared
}

func guardianObservation(target declarativerelease.TargetIdentity) declarativerelease.Observation {
	identity := declarativerelease.ResourceIdentity{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "fugue-system", Name: "edge-control-de"}
	imageID := target.ImageRef[strings.LastIndex(target.ImageRef, "@")+1:]
	return declarativerelease.Observation{
		Present: true, Primary: identity, UID: "uid", ResourceVersion: "10", Generation: 4, ObservedGeneration: 4,
		Desired: 1, Updated: 1, Ready: 1, Available: 1, ImageRef: target.ImageRef, ImageID: imageID,
		ConfigSHA: target.ConfigSHA, ManifestSHA: target.ManifestSHA, OCIRevision: target.OCIRevision,
		TemplateDigest: testDigest, HealthDigest: otherDigest, FieldManagers: []string{"edge-control-de-declarative"},
		Resources: []declarativerelease.ResourceObservation{{Identity: identity, Present: true, UID: "uid", ResourceVersion: "10", Generation: 4, ObjectDigest: testDigest, FieldManagers: []string{"edge-control-de-declarative"}}},
	}
}

func stableDataHealth(t *testing.T, data map[string]string) []declarativerelease.HealthProbe {
	t.Helper()
	plan := testkit.Must(declarativerelease.DecodePlan(strings.NewReader(data["release-plan.json"])))(t)
	return plan.Releases[0].Health
}

func TestCommittedReleaseTargetAliasRetainsEveryServingIdentity(t *testing.T) {
	key := Key{Component: "edge-worker", Group: "group-a"}
	canonical := testkit.Must(NewReleaseRecord(key, testSHA, testDigest, testDigest, testDigest, testDigest))(t)
	alias := testkit.Must(NewReleaseRecord(key, testSHA, testDigest, testDigest, otherDigest, testDigest))(t)
	testkit.Require(t, SameCommittedReleaseTarget(alias, canonical), "verified target with predecessor alias rejected")
	for name, change := range map[string]func(*ReleaseRecord){
		"component": func(r *ReleaseRecord) { r.Component = "foreign" },
		"group":     func(r *ReleaseRecord) { r.Group = "foreign" },
		"code":      func(r *ReleaseRecord) { r.ConfigSHA = strings.Repeat("2", 40) },
		"image":     func(r *ReleaseRecord) { r.ImageDigest = otherDigest },
		"manifest":  func(r *ReleaseRecord) { r.ManifestDigest = otherDigest },
		"health":    func(r *ReleaseRecord) { r.HealthContractDigest = otherDigest },
	} {
		t.Run(name, func(t *testing.T) {
			value := alias
			change(&value)
			value.RecordDigest = ""
			raw, _ := declarativerelease.CanonicalJSON(value)
			value.RecordDigest = digest(raw)
			testkit.Require(t, !SameCommittedReleaseTarget(value, canonical), "different target adopted")
		})
	}
}

func TestPreflightBlockUsesTheTypedCause(t *testing.T) {
	var release declarativerelease.PlanRelease
	release.ComponentID = "worker"
	wrapped := errors.Join(errors.New("translated context"), ErrNodeWorkerGroupMode)
	conflict := PreflightAttempt("revision", release, wrapped)
	if conflict.ReasonCode != "node_local_worker" || conflict.Outcome != "preflight_blocked" {
		t.Fatalf("typed error lost: %+v", conflict)
	}
	lookalike := PreflightAttempt("revision", release, errors.New(wrapped.Error()))
	if lookalike.ReasonCode == conflict.ReasonCode {
		t.Fatal("user-facing text determined the current preflight decision")
	}
}
