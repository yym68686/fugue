package releaseguardian

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"fugue/internal/declarativerelease"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"
)

const (
	maxRecordBytes = 900 << 10
)

type TargetConfig struct {
	Key               Key
	Namespace         string
	MonitorComponent  string
	DependencyService string
}

func (config TargetConfig) Validate() error {
	if config.Key.Validate() != nil || !componentPattern.MatchString(config.Namespace) ||
		!componentPattern.MatchString(config.MonitorComponent) || !componentPattern.MatchString(config.DependencyService) {
		return errors.New("release guardian target configuration is invalid")
	}
	return nil
}

type KubeStore struct {
	client  kubernetes.Interface
	targets map[Key]TargetConfig
	now     func() time.Time
}

func NewKubeStore(client kubernetes.Interface, targets []TargetConfig) (*KubeStore, error) {
	if client == nil || len(targets) == 0 {
		return nil, errors.New("release guardian Kubernetes store configuration is invalid")
	}
	values := make(map[Key]TargetConfig, len(targets))
	for _, target := range targets {
		if target.Validate() != nil {
			return nil, errors.New("release guardian Kubernetes target is invalid")
		}
		if _, exists := values[target.Key]; exists {
			return nil, errors.New("release guardian Kubernetes target is duplicated")
		}
		values[target.Key] = target
	}
	return &KubeStore{client: client, targets: values, now: time.Now}, nil
}

func (store *KubeStore) Keys() []Key {
	keys := make([]Key, 0, len(store.targets))
	for key := range store.targets {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(left, right int) bool { return keys[left].String() < keys[right].String() })
	return keys
}

type storedRelease struct {
	record               ReleaseRecord
	currentRecord        ReleaseRecord
	desired              DesiredRelease
	currentRecordDigest  string
	bundle               ExecutionBundle
	currentBundle        ExecutionBundle
	currentMonitorData   map[string]string
	desiredRV            string
	statusRV             string
	previousStatus       *ReleaseStatus
	failed               *failedCandidate
	managed              bool
	lkgMonitorDigest     string
	desiredRecordMissing bool
}

func (store *KubeStore) Load(ctx context.Context, key Key) (Snapshot, error) {
	target, exists := store.targets[key]
	if !exists {
		return Snapshot{}, errors.New("release guardian target is not configured")
	}
	stored, err := store.loadRelease(ctx, target)
	if err != nil {
		return Snapshot{}, err
	}
	now := store.now().UTC()
	local := store.localHealth(ctx, stored.currentBundle.Release, stored.currentBundle.Prepared.Forward, stored.currentBundle.Forward, now)
	dependency := store.dependencyHealth(ctx, target, now)
	route := store.routeHealth(ctx, target, stored.currentRecordDigest, now)
	return Snapshot{
		Key: key, Record: stored.record, Desired: stored.desired,
		CurrentRecordDigest: stored.currentRecordDigest, LastSuccessfulLKG: stored.currentRecordDigest,
		Health:                HealthSnapshot{Local: local, Dependency: dependency, Route: route},
		StatusResourceVersion: stored.statusRV, DesiredResourceVersion: stored.desiredRV,
		PreviousStatus: stored.previousStatus,
		Bundle:         stored.bundle, CurrentMonitorData: stored.currentMonitorData,
		LKGMonitorRecordDigest: stored.lkgMonitorDigest, DesiredRecordMissing: stored.desiredRecordMissing, Managed: stored.managed,
	}, nil
}

func (store *KubeStore) LoadRecord(ctx context.Context, key Key) (ReleaseRecord, error) {
	target, exists := store.targets[key]
	if !exists {
		return ReleaseRecord{}, errors.New("release guardian target is not configured")
	}
	stored, err := store.loadRelease(ctx, target)
	if err != nil {
		return ReleaseRecord{}, err
	}
	return stored.currentRecord, nil
}

// LoadStableLKG returns the byte-exact forward manifest from the immutable
// monitor record that currently represents production. It is read-only and
// binds the requested predecessor identity before CI uses those bytes as the
// Guardian candidate's rollback target.
func (store *KubeStore) LoadStableLKG(ctx context.Context, key Key, release declarativerelease.PlanRelease) ([]byte, error) {
	target, exists := store.targets[key]
	if !exists || release.ComponentID != key.Component || release.Delivery == nil ||
		release.Delivery.Writer != "guardian" || release.Delivery.Group != key.Group || !release.ExpectedPreviousPresent {
		return nil, errors.New("stable Guardian LKG request is invalid")
	}
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	var recordMap *corev1.ConfigMap
	var err error
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		recordMap, err = store.loadStableMonitorMap(ctx, target)
		if err == nil {
			break
		}
		if !retryableKubernetesRead(err) {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("stable Guardian LKG unavailable: %w (last read: %v)", ctx.Err(), err)
		case <-ticker.C:
		}
	}
	_, artifact, prepared, monitor, forward, _, err := decodeStableRecord(recordMap.Data)
	if err != nil {
		return nil, err
	}
	for _, field := range []struct{ name, expected, observed string }{
		{"component", release.ComponentID, monitor.Component},
		{"prepared component", release.ComponentID, prepared.Component},
		{"config SHA", release.ExpectedPreviousConfigSHA, monitor.ConfigSHA},
		{"forward config SHA", release.ExpectedPreviousConfigSHA, prepared.Forward.ConfigSHA},
		{"manifest SHA", release.ExpectedPreviousManifestSHA, prepared.Forward.ManifestSHA},
		{"OCI revision", release.ExpectedPreviousOCIRevision, prepared.Forward.OCIRevision},
		{"image digest", release.ExpectedPreviousImageDigest, artifact.TopDigest},
		{"image reference", release.PredecessorRepository() + "@" + release.ExpectedPreviousImageDigest, prepared.Forward.ImageRef},
		{"forward digest", monitor.ForwardManifestDigest, digest(forward)},
	} {
		if field.expected != field.observed {
			return nil, fmt.Errorf("stable Guardian LKG does not match the declared predecessor: %s expected %q, observed %q (record %s)", field.name, field.expected, field.observed, monitor.RecordDigest)
		}
	}
	return append([]byte(nil), forward...), nil
}

// Reading the positive LKG must not depend on a failed candidate or its status.
func (store *KubeStore) loadStableMonitorMap(ctx context.Context, target TargetConfig) (*corev1.ConfigMap, error) {
	configMaps := store.client.CoreV1().ConfigMaps(target.Namespace)
	stateName := "fugue-release-monitor-" + target.MonitorComponent
	state, err := configMaps.Get(ctx, stateName, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("read stable monitor pointer: %w", err)
	}
	recordName := strings.TrimSpace(state.Data["recordName"])
	if !strings.HasPrefix(recordName, "fugue-release-record-"+target.MonitorComponent+"-") {
		return nil, errors.New("stable monitor pointer is invalid")
	}
	recordMap, err := configMaps.Get(ctx, recordName, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("read immutable stable release record: %w", err)
	}
	if recordMap.Immutable == nil || !*recordMap.Immutable || totalConfigMapBytes(recordMap.Data) > maxRecordBytes {
		return nil, errors.New("stable release record metadata is invalid")
	}
	var monitor declarativerelease.MonitorRecord
	if err := decodeStrict([]byte(recordMap.Data["record.json"]), &monitor); err != nil ||
		recordName != monitorRecordNameFromDigest(target.MonitorComponent, monitor.RecordDigest) {
		return nil, errors.New("stable monitor pointer does not match the immutable record digest")
	}
	return recordMap, nil
}

func (store *KubeStore) loadRelease(ctx context.Context, target TargetConfig) (storedRelease, error) {
	configMaps := store.client.CoreV1().ConfigMaps(target.Namespace)
	recordMap, err := store.loadStableMonitorMap(ctx, target)
	if err != nil {
		return storedRelease{}, err
	}
	plan, artifact, prepared, monitor, forward, lkg, err := decodeStableRecord(recordMap.Data)
	if err != nil {
		return storedRelease{}, err
	}
	release, found := releaseForComponent(plan, target.MonitorComponent)
	if monitor.Component != target.MonitorComponent || prepared.Component != target.MonitorComponent || !found {
		return storedRelease{}, errors.New("stable release record component binding is invalid")
	}
	healthRaw, err := declarativerelease.CanonicalJSON(release.Health)
	if err != nil {
		return storedRelease{}, err
	}
	stableRecord, err := NewReleaseRecord(target.Key, prepared.ConfigSHA, artifact.TopDigest, monitor.ForwardManifestDigest, monitor.RecordDigest, digest(healthRaw))
	if err != nil {
		return storedRelease{}, err
	}
	stableFiles, err := executionFilesFromStrings(recordMap.Data)
	if err != nil {
		return storedRelease{}, err
	}
	stableBundle := ExecutionBundle{Plan: plan, Artifact: artifact, Prepared: prepared, Release: release, Forward: forward, LKG: lkg, Files: stableFiles}
	desired := DesiredRelease{APIVersion: APIVersion, Kind: DesiredReleaseKind, Component: target.Key.Component, Group: target.Key.Group, RecordDigest: stableRecord.RecordDigest, Generation: 1}
	selectedRecord, selectedBundle := stableRecord, stableBundle
	// The stable record is itself the exact rollback anchor for the next
	// release.  Once DesiredRelease points back to that record after a known
	// compensation, do not walk the stable record's older LKG chain: the
	// prober and the next publisher must remain bound to the current production
	// monitor record.
	lkgMonitorDigest := monitor.RecordDigest
	desiredRecordMissing := false
	desiredRV := ""
	managed := false
	desiredMap, desiredErr := configMaps.Get(ctx, desiredName(target.Key), metav1.GetOptions{})
	if desiredErr == nil {
		managed = true
		desiredRV = desiredMap.ResourceVersion
		if err := decodeStrict([]byte(desiredMap.Data["desired.json"]), &desired); err != nil || desired.Key() != target.Key || desired.Validate() != nil {
			return storedRelease{}, errors.New("desired release pointer is invalid")
		}
		if desired.RecordDigest != stableRecord.RecordDigest {
			var candidateErr error
			selectedRecord, selectedBundle, lkgMonitorDigest, candidateErr = store.loadCandidate(ctx, target, desired)
			if apierrors.IsNotFound(candidateErr) {
				// Keep the current monitor authoritative when retention pruned the candidate.
				desiredRecordMissing = true
				selectedRecord, selectedBundle, lkgMonitorDigest = stableRecord, stableBundle, monitor.RecordDigest
			} else if candidateErr != nil {
				return storedRelease{}, candidateErr
			}
		}
	} else if !apierrors.IsNotFound(desiredErr) {
		return storedRelease{}, desiredErr
	}
	currentRecord, currentBundle := stableRecord, stableBundle
	if stableMatchesRecord(monitor, artifact, selectedRecord) {
		currentRecord, currentBundle = selectedRecord, selectedBundle
	}
	currentRecordDigest := currentRecord.RecordDigest
	statusRV := ""
	var previousStatus *ReleaseStatus
	var failed *failedCandidate
	if status, statusErr := configMaps.Get(ctx, statusName(target.Key), metav1.GetOptions{}); statusErr == nil {
		statusRV = status.ResourceVersion
		var decoded ReleaseStatus
		if err := readStatus(status.Data, &decoded); err != nil || decoded.Key() != target.Key {
			return storedRelease{}, errors.New("release status payload is invalid")
		}
		observedAt, err := time.Parse(time.RFC3339Nano, decoded.ObservedAt)
		if err != nil || decoded.Validate(observedAt) != nil {
			return storedRelease{}, errors.New("release status digest binding is invalid")
		}
		previousStatus = &decoded
		failed = retainedFailure(status.Data, desired, decoded)
	} else if !apierrors.IsNotFound(statusErr) {
		return storedRelease{}, statusErr
	}
	monitorData := make(map[string]string, len(recordMap.Data))
	for name, value := range recordMap.Data {
		monitorData[name] = value
	}
	return storedRelease{
		record: selectedRecord, currentRecord: currentRecord, desired: desired, currentRecordDigest: currentRecordDigest,
		bundle: selectedBundle, currentBundle: currentBundle, currentMonitorData: monitorData,
		desiredRV: desiredRV, statusRV: statusRV, previousStatus: previousStatus, failed: failed, managed: managed, lkgMonitorDigest: lkgMonitorDigest,
		desiredRecordMissing: desiredRecordMissing,
	}, nil
}

func (store *KubeStore) loadCandidate(ctx context.Context, target TargetConfig, desired DesiredRelease) (ReleaseRecord, ExecutionBundle, string, error) {
	configMaps := store.client.CoreV1().ConfigMaps(target.Namespace)
	candidateMap, err := configMaps.Get(ctx, releaseRecordName(target.Key, desired.RecordDigest), metav1.GetOptions{})
	if err != nil {
		return ReleaseRecord{}, ExecutionBundle{}, "", fmt.Errorf("read immutable Guardian release record: %w", err)
	}
	var selectedRecord ReleaseRecord
	if candidateMap.Immutable == nil || !*candidateMap.Immutable || totalConfigMapBytes(candidateMap.Data) > maxRecordBytes {
		return ReleaseRecord{}, ExecutionBundle{}, "", errors.New("Guardian release record metadata is invalid")
	} else if err := decodeStrict([]byte(candidateMap.Data["guardian-record.json"]), &selectedRecord); err != nil || selectedRecord.Validate() != nil || selectedRecord.Key() != target.Key || selectedRecord.RecordDigest != desired.RecordDigest {
		return ReleaseRecord{}, ExecutionBundle{}, "", errors.New("Guardian release record envelope is invalid")
	}

	lkgMonitorDigest := strings.TrimSpace(candidateMap.Data["lkg-monitor-record-digest"])
	if !digestPattern.MatchString(lkgMonitorDigest) {
		return ReleaseRecord{}, ExecutionBundle{}, "", errors.New("Guardian release record LKG monitor binding is invalid")
	}
	candidateData := make(map[string]string, len(candidateMap.Data))
	for name, value := range candidateMap.Data {
		candidateData[name] = value
	}
	executionMap, executionErr := configMaps.Get(ctx, executionSnapshotName(target.Key, desired.Generation), metav1.GetOptions{})
	if executionErr == nil {
		if executionMap.Immutable == nil || !*executionMap.Immutable || totalConfigMapBytes(executionMap.Data) > maxRecordBytes ||
			!stringMapEqual(executionMap.Labels, guardianLabels(target.Key)) ||
			strings.TrimSpace(executionMap.Data["record-digest"]) != desired.RecordDigest ||
			strings.TrimSpace(executionMap.Data["execution-plan.json"]) == "" || len(executionMap.Data) != 2 {
			return ReleaseRecord{}, ExecutionBundle{}, "", errors.New("Guardian execution snapshot metadata is invalid")
		}
		candidateData["execution-plan.json"] = executionMap.Data["execution-plan.json"]
	} else if !apierrors.IsNotFound(executionErr) {
		return ReleaseRecord{}, ExecutionBundle{}, "", fmt.Errorf("read immutable Guardian execution snapshot: %w", executionErr)
	}
	candidateFiles, err := executionFilesFromStrings(candidateData)
	if err != nil {
		return ReleaseRecord{}, ExecutionBundle{}, "", err
	}
	selectedBundle, err := DecodeExecutionBundle(candidateFiles, target.Key)
	if err != nil {
		return ReleaseRecord{}, ExecutionBundle{}, "", err
	}
	want, err := selectedBundle.ReleaseRecord(target.Key, selectedRecord.LKGRecordDigest)
	if err != nil || want != selectedRecord {
		return ReleaseRecord{}, ExecutionBundle{}, "", errors.New("Guardian release record does not match its canonical execution bundle")
	}

	return selectedRecord, selectedBundle, lkgMonitorDigest, nil
}

func stableMatchesRecord(monitor declarativerelease.MonitorRecord, artifact declarativerelease.ArtifactReceipt, record ReleaseRecord) bool {
	return monitor.ConfigSHA == record.ConfigSHA && artifact.TopDigest == record.ImageDigest && monitor.ForwardManifestDigest == record.ManifestDigest
}

func decodeStableRecord(data map[string]string) (declarativerelease.Plan, declarativerelease.ArtifactReceipt, declarativerelease.ExecutionPlan, declarativerelease.MonitorRecord, []byte, []byte, error) {
	for _, name := range []string{"release-plan.json", "artifact-receipt.json", "execution-plan.json", "forward.json", "lkg.json", "record.json", "terminal-result.json"} {
		if strings.TrimSpace(data[name]) == "" {
			return declarativerelease.Plan{}, declarativerelease.ArtifactReceipt{}, declarativerelease.ExecutionPlan{}, declarativerelease.MonitorRecord{}, nil, nil, fmt.Errorf("stable release record lacks %s", name)
		}
	}
	forward, lkg := []byte(data["forward.json"]), []byte(data["lkg.json"])
	plan, err := declarativerelease.DecodePlan(strings.NewReader(data["release-plan.json"]))
	if err != nil {
		return declarativerelease.Plan{}, declarativerelease.ArtifactReceipt{}, declarativerelease.ExecutionPlan{}, declarativerelease.MonitorRecord{}, nil, nil, err
	}
	artifact, err := declarativerelease.DecodeArtifactReceipt(strings.NewReader(data["artifact-receipt.json"]))
	if err != nil {
		return declarativerelease.Plan{}, declarativerelease.ArtifactReceipt{}, declarativerelease.ExecutionPlan{}, declarativerelease.MonitorRecord{}, nil, nil, err
	}
	prepared, err := declarativerelease.DecodeRecordedExecutionPlan(strings.NewReader(data["execution-plan.json"]), plan, forward, lkg)
	if err != nil {
		return declarativerelease.Plan{}, declarativerelease.ArtifactReceipt{}, declarativerelease.ExecutionPlan{}, declarativerelease.MonitorRecord{}, nil, nil, err
	}
	var monitor declarativerelease.MonitorRecord
	if err := decodeStrict([]byte(data["record.json"]), &monitor); err != nil {
		return declarativerelease.Plan{}, declarativerelease.ArtifactReceipt{}, declarativerelease.ExecutionPlan{}, declarativerelease.MonitorRecord{}, nil, nil, err
	}
	terminal, err := declarativerelease.DecodeExecutionResult(strings.NewReader(data["terminal-result.json"]))
	if err != nil {
		return declarativerelease.Plan{}, declarativerelease.ArtifactReceipt{}, declarativerelease.ExecutionPlan{}, declarativerelease.MonitorRecord{}, nil, nil, err
	}
	if monitor.Validate(plan, artifact, prepared, terminal, forward, lkg) != nil || monitor.ConfigSHA != prepared.ConfigSHA || monitor.ArtifactDigest != artifact.ReceiptDigest || monitor.ExecutionPlanDigest != prepared.PlanDigest ||
		monitor.ForwardManifestDigest != digest(bytes.TrimSpace(forward)) || monitor.LKGManifestDigest != digest(bytes.TrimSpace(lkg)) {
		return declarativerelease.Plan{}, declarativerelease.ArtifactReceipt{}, declarativerelease.ExecutionPlan{}, declarativerelease.MonitorRecord{}, nil, nil, errors.New("stable release record digest binding is invalid")
	}
	return plan, artifact, prepared, monitor, bytes.TrimSpace(forward), bytes.TrimSpace(lkg), nil
}

func (store *KubeStore) localHealth(ctx context.Context, release declarativerelease.PlanRelease, target declarativerelease.TargetIdentity, manifest []byte, now time.Time) LayerHealth {
	healthy := func(evidence any) LayerHealth {
		raw, _ := declarativerelease.CanonicalJSON(evidence)
		return LayerHealth{State: HealthHealthy, EvidenceDigest: digest(raw), ObservedAt: now.Format(time.RFC3339Nano)}
	}
	failure := func(err error) LayerHealth {
		var observed *workloadFailure
		if !errors.As(err, &observed) {
			observed = observedFailure(release.Workload.Kind, release.Workload.Name, primary, target.ConfigSHA, err)
		}
		layer := healthy(observed.fault)
		layer.State, layer.Workload, layer.Reason = HealthDegraded, observed.fault, err.Error()
		if !layer.Workload.valid() {
			layer.State = HealthUnknown
		}
		return layer
	}
	degraded := func(reason string) LayerHealth { return failure(errors.New(reason)) }
	var selector labels.Selector
	var daemonSet *appsv1.DaemonSet
	var deployment *appsv1.Deployment
	var desired, updated, ready, available int32
	var generation, observed int64
	switch release.Workload.Kind {
	case "Deployment":
		workload, err := store.client.AppsV1().Deployments(release.Workload.Namespace).Get(ctx, release.Workload.Name, metav1.GetOptions{})
		if err != nil {
			return failure(fmt.Errorf("read Deployment: %w: %v", errObservation, err))
		}
		if err := workloadIdentityMatchesDeployment(workload, release, target); err != nil {
			return failure(err)
		}
		deployment = workload
		selector, err = podTemplateLabelSelector(workload.Spec.Template.Labels)
		if err != nil {
			return degraded("Deployment Pod template labels are invalid")
		}
		desired = derefReplicas(workload.Spec.Replicas)
		updated, ready, available = workload.Status.UpdatedReplicas, workload.Status.ReadyReplicas, workload.Status.AvailableReplicas
		generation, observed = workload.Generation, workload.Status.ObservedGeneration
	case "DaemonSet":
		workload, err := store.client.AppsV1().DaemonSets(release.Workload.Namespace).Get(ctx, release.Workload.Name, metav1.GetOptions{})
		if err != nil {
			return failure(fmt.Errorf("read DaemonSet: %w: %v", errObservation, err))
		}
		if err := workloadIdentityMatchesDaemonSet(workload, release, target); err != nil {
			return failure(err)
		}
		if evidence, handled, err := store.heldEdgeWorkloadHealth(ctx, release, target, workload); handled {
			if err != nil {
				return failure(err)
			}
			members, err := store.componentWorkloadHealth(ctx, release, target, manifest)
			if err != nil {
				return failure(err)
			}
			return healthy(map[string]any{"requiredWorkload": evidence, "componentWorkloads": members, "membership": "explicit-release-hold"})
		}
		daemonSet = workload
		selector, err = podTemplateLabelSelector(workload.Spec.Template.Labels)
		if err != nil {
			return degraded("DaemonSet Pod template labels are invalid")
		}
		desired, updated, ready, available = workload.Status.DesiredNumberScheduled, workload.Status.UpdatedNumberScheduled, workload.Status.NumberReady, workload.Status.NumberAvailable
		generation, observed = workload.Generation, workload.Status.ObservedGeneration
	default:
		return degraded("unsupported workload kind")
	}
	if desired < 1 || updated != desired || ready != desired || available != desired || observed != generation {
		return failure(fmt.Errorf("%w desired=%d updated=%d ready=%d available=%d generation=%d observed=%d", errRollout, desired, updated, ready, available, generation, observed))
	}
	pods, err := store.client.CoreV1().Pods(release.Workload.Namespace).List(ctx, metav1.ListOptions{LabelSelector: selector.String()})
	if err != nil {
		return failure(fmt.Errorf("cannot read workload pod inventory: %w", errObservation))
	}
	activePods, retiredPods, err := store.workloadHealthPods(ctx, pods.Items, daemonSet)
	if err == nil && deployment != nil {
		activePods, retiredPods, err = store.deploymentHealthPods(ctx, activePods, deployment)
	}
	if err != nil {
		return failure(fmt.Errorf("cannot classify workload pod inventory: %w: %v", errObservation, err))
	}
	if len(activePods) != int(desired) {
		return degraded("workload pod inventory is incomplete")
	}
	for _, pod := range activePods {
		if pod.DeletionTimestamp != nil || !podReady(pod) {
			return degraded("workload Pod is not Ready")
		}
		for _, status := range pod.Status.ContainerStatuses {
			if status.Name == release.Workload.Container && status.ImageID == "" {
				return degraded("workload container lacks immutable image identity")
			}
		}
	}
	componentWorkloads, err := store.componentWorkloadHealth(ctx, release, target, manifest)
	if err != nil {
		return failure(err)
	}
	return healthy(map[string]any{
		"desired": desired, "updated": updated, "ready": ready, "available": available,
		"generation": generation, "image": target.ImageRef, "componentWorkloads": componentWorkloads, "retiredPods": retiredPods,
	})
}

type workloadHealthEvidence struct {
	Kind                string                     `json:"kind"`
	Name                string                     `json:"name"`
	Desired             int32                      `json:"desired"`
	Updated             int32                      `json:"updated"`
	Ready               int32                      `json:"ready"`
	Available           int32                      `json:"available"`
	Generation          int64                      `json:"generation"`
	RetiredPods         []retiredPodHealthEvidence `json:"retired_pods,omitempty"`
	RequiredNodeUIDs    map[string]string          `json:"required_node_uids,omitempty"`
	ReleaseHoldNodeUIDs map[string]string          `json:"release_hold_node_uids,omitempty"`
}

// componentWorkloadHealth keeps continuous Guardian health component-scoped:
// every Deployment/DaemonSet explicitly named by the immutable health
// contract must have converged to the same target identity.  This matters for
// multi-workload components such as an Edge worker group, where the primary
// front can remain Ready while one inactive worker slot has crashed or drifted.
func (store *KubeStore) componentWorkloadHealth(ctx context.Context, release declarativerelease.PlanRelease, target declarativerelease.TargetIdentity, manifest []byte) ([]workloadHealthEvidence, error) {
	if release.Transition != nil && release.Transition.Type == "edge-group-ab" && release.Transition.EdgeGroupAB != nil {
		return store.edgeGroupComponentWorkloadHealth(ctx, release, target)
	}
	seen := map[string]bool{}
	result := make([]workloadHealthEvidence, 0, len(release.Health))
	for _, probe := range release.Health {
		if probe.Type != "deployment" && probe.Type != "daemonset" {
			continue
		}
		key := probe.Type + "/" + probe.Name
		if seen[key] {
			continue
		}
		seen[key] = true
		desiredTarget, err := guardianDeclaredWorkloadTarget(release, target, manifest, probe.Type, probe.Name)
		if err != nil {
			return nil, err
		}
		evidence, err := store.oneWorkloadHealth(ctx, release, desiredTarget, probe.Type, probe.Name)
		if err != nil {
			return nil, err
		}
		result = append(result, evidence)
	}
	if len(result) == 0 {
		return nil, fmt.Errorf("%w: component health contract has no workload probe", errObservation)
	}
	return result, nil
}

func (store *KubeStore) edgeGroupComponentWorkloadHealth(ctx context.Context, release declarativerelease.PlanRelease, target declarativerelease.TargetIdentity) ([]workloadHealthEvidence, error) {
	transition := release.Transition.EdgeGroupAB
	authorities, err := NewAuthorityStore(store.client, release.Workload.Namespace)
	if err != nil {
		return nil, err
	}
	current, _, _, err := authorities.LoadCurrent(ctx, transition.GroupID)
	if err != nil {
		return nil, fmt.Errorf("read Edge CurrentAuthority: %w: %v", errObservation, err)
	}
	separator := strings.LastIndex(target.ImageRef, "@")
	if current.CurrentWorkerSourceSHA != target.ConfigSHA || separator < 1 ||
		current.CurrentWorkerImageDigest != target.ImageRef[separator+1:] ||
		current.PreviousRecordDigest == "" || current.PreviousWorkerSlot == current.CurrentWorkerSlot ||
		current.PreviousWorkerSourceSHA == "" || current.PreviousWorkerImageDigest == "" {
		return nil, fmt.Errorf("%w: Edge CurrentAuthority does not bind the stable current/previous workloads", errObservation)
	}
	previous := declarativerelease.TargetIdentity{Present: true, ConfigSHA: current.PreviousWorkerSourceSHA,
		ManifestSHA: current.PreviousWorkerSourceSHA, OCIRevision: current.PreviousWorkerSourceSHA,
		ImageRef: target.ImageRef[:separator+1] + current.PreviousWorkerImageDigest}
	var inactivePending *workloadFailure
	seen := map[string]bool{}
	result := make([]workloadHealthEvidence, 0, len(release.Health))
	for _, probe := range release.Health {
		if probe.Type != "daemonset" {
			continue
		}
		if seen[probe.Name] {
			continue
		}
		seen[probe.Name] = true
		desiredTarget := target
		switch probe.Name {
		case transition.FrontName:
		case transition.WorkerAName:
			if current.CurrentWorkerSlot != AuthoritySlotA {
				desiredTarget = previous
			}
		case transition.WorkerBName:
			if current.CurrentWorkerSlot != AuthoritySlotB {
				desiredTarget = previous
			}
		default:
			return nil, fmt.Errorf("%w: Edge health DaemonSet/%s is not authority-bound", errObservation, probe.Name)
		}
		evidence, err := store.oneWorkloadHealth(ctx, release, desiredTarget, probe.Type, probe.Name)
		// Verify the serving pair even when the inactive slot appears first.
		isPrevious := (probe.Name == transition.WorkerAName && current.PreviousWorkerSlot == AuthoritySlotA) ||
			(probe.Name == transition.WorkerBName && current.PreviousWorkerSlot == AuthoritySlotB)
		if isPrevious && (errors.Is(err, errHeldEdgePodNotReady) || errors.Is(err, errRollout) || errors.Is(err, errMemberIdentity)) {
			inactivePending = observedFailure("DaemonSet", probe.Name, inactive, previous.ConfigSHA, err)
			continue
		}
		if err != nil {
			return nil, err
		}
		result = append(result, evidence)
	}
	if inactivePending != nil && len(result) == 2 {
		return nil, inactivePending
	}
	if len(result) != 3 {
		return nil, fmt.Errorf("%w: Edge health contract does not cover Front and both Worker slots", errObservation)
	}
	return result, nil
}

func guardianDeclaredWorkloadTarget(release declarativerelease.PlanRelease, fallback declarativerelease.TargetIdentity, manifest []byte, probeType, name string) (declarativerelease.TargetIdentity, error) {
	if len(manifest) == 0 || release.Transition == nil || release.Transition.EdgeGroupAB == nil {
		return fallback, nil
	}
	kind := "DaemonSet"
	apiVersion := "apps/v1"
	if probeType == "deployment" {
		kind = "Deployment"
	}
	identity := declarativerelease.ResourceIdentity{APIVersion: apiVersion, Kind: kind, Namespace: release.Workload.Namespace, Name: name}
	item, err := declarativerelease.ResourceSetItem(manifest, identity)
	if err != nil {
		return declarativerelease.TargetIdentity{}, fmt.Errorf("read stable health workload %s/%s: %w", probeType, name, err)
	}
	metadata, _ := item["metadata"].(map[string]any)
	spec, _ := item["spec"].(map[string]any)
	template, _ := spec["template"].(map[string]any)
	templateMetadata, _ := template["metadata"].(map[string]any)
	annotations := stringInterfaceMap(metadata["annotations"])
	templateAnnotations := stringInterfaceMap(templateMetadata["annotations"])
	containerName := release.Workload.Container
	if name == release.Transition.EdgeGroupAB.WorkerAName || name == release.Transition.EdgeGroupAB.WorkerBName {
		containerName = release.Transition.EdgeGroupAB.WorkerContainer
	} else if name == release.Transition.EdgeGroupAB.FrontName {
		containerName = "edge-front"
	}
	image := ""
	templateSpec, _ := template["spec"].(map[string]any)
	for _, raw := range interfaceSlice(templateSpec["containers"]) {
		container, _ := raw.(map[string]any)
		if fmt.Sprint(container["name"]) == containerName {
			image = fmt.Sprint(container["image"])
		}
	}
	result := declarativerelease.TargetIdentity{Present: true, ConfigSHA: annotations["fugue.pro/production-config-sha"],
		OCIRevision: templateAnnotations["fugue.pro/oci-revision"], ImageRef: image}
	if result.ConfigSHA == "" || result.OCIRevision == "" || result.ImageRef == "" {
		return declarativerelease.TargetIdentity{}, fmt.Errorf("stable health workload %s/%s lacks immutable identity", probeType, name)
	}
	return result, nil
}

func stringInterfaceMap(value any) map[string]string {
	result := map[string]string{}
	raw, _ := value.(map[string]any)
	for key, item := range raw {
		result[key] = fmt.Sprint(item)
	}
	return result
}

func interfaceSlice(value any) []any {
	result, _ := value.([]any)
	return result
}

func (store *KubeStore) oneWorkloadHealth(ctx context.Context, release declarativerelease.PlanRelease, target declarativerelease.TargetIdentity, probeType, name string) (_ workloadHealthEvidence, failure error) {
	var selector labels.Selector
	var daemonSet *appsv1.DaemonSet
	var deployment *appsv1.Deployment
	var desired, updated, ready, available int32
	var generation, observed int64
	var podNamespace string
	kind := "DaemonSet"
	defer func() {
		if failure != nil {
			failure = observedFailure(kind, name, member, target.ConfigSHA, failure)
		}
	}()
	if probeType == "deployment" {
		kind = "Deployment"
		workload, err := store.client.AppsV1().Deployments(release.Workload.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return workloadHealthEvidence{}, fmt.Errorf("read health Deployment/%s: %w: %v", name, errObservation, err)
		}
		if err := workloadReleaseIdentity(release, target, "Deployment", name, workload.Annotations, workload.Spec.Template.Annotations, workload.Spec.Template.Spec.Containers, workload.Spec.Template.Spec.InitContainers); err != nil {
			return workloadHealthEvidence{}, err
		}
		deployment = workload
		selector, err = podTemplateLabelSelector(workload.Spec.Template.Labels)
		if err != nil {
			return workloadHealthEvidence{}, fmt.Errorf("health Deployment/%s Pod template labels are invalid", name)
		}
		desired, updated, ready, available = derefReplicas(workload.Spec.Replicas), workload.Status.UpdatedReplicas, workload.Status.ReadyReplicas, workload.Status.AvailableReplicas
		generation, observed, podNamespace = workload.Generation, workload.Status.ObservedGeneration, workload.Namespace
	} else {
		workload, err := store.client.AppsV1().DaemonSets(release.Workload.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return workloadHealthEvidence{}, fmt.Errorf("read health DaemonSet/%s: %w: %v", name, errObservation, err)
		}
		if err := workloadReleaseIdentity(release, target, "DaemonSet", name, workload.Annotations, workload.Spec.Template.Annotations, workload.Spec.Template.Spec.Containers, workload.Spec.Template.Spec.InitContainers); err != nil {
			return workloadHealthEvidence{}, err
		}
		if evidence, handled, err := store.heldEdgeWorkloadHealth(ctx, release, target, workload); handled {
			return evidence, err
		}
		daemonSet = workload
		selector, err = podTemplateLabelSelector(workload.Spec.Template.Labels)
		if err != nil {
			return workloadHealthEvidence{}, fmt.Errorf("health DaemonSet/%s Pod template labels are invalid", name)
		}
		desired, updated, ready, available = workload.Status.DesiredNumberScheduled, workload.Status.UpdatedNumberScheduled, workload.Status.NumberReady, workload.Status.NumberAvailable
		generation, observed, podNamespace = workload.Generation, workload.Status.ObservedGeneration, workload.Namespace
	}
	if desired < 1 || updated != desired || ready != desired || available != desired || observed != generation {
		return workloadHealthEvidence{}, fmt.Errorf("health %s/%s %w desired=%d updated=%d ready=%d available=%d generation=%d observed=%d", probeType, name, errRollout, desired, updated, ready, available, generation, observed)
	}
	pods, err := store.client.CoreV1().Pods(podNamespace).List(ctx, metav1.ListOptions{LabelSelector: selector.String()})
	if err != nil {
		return workloadHealthEvidence{}, fmt.Errorf("read health %s/%s Pod inventory: %w: %v", probeType, name, errObservation, err)
	}
	activePods, retiredPods, err := store.workloadHealthPods(ctx, pods.Items, daemonSet)
	if err == nil && deployment != nil {
		activePods, retiredPods, err = store.deploymentHealthPods(ctx, activePods, deployment)
	}
	if err != nil {
		return workloadHealthEvidence{}, fmt.Errorf("health %s/%s Pod placement: %w: %v", probeType, name, errObservation, err)
	}
	if len(activePods) != int(desired) {
		return workloadHealthEvidence{}, fmt.Errorf("health %s/%s Pod inventory is incomplete", probeType, name)
	}
	artifactContainers := artifactTargetContainers(release, kind, name)
	if len(artifactContainers) == 0 {
		return workloadHealthEvidence{}, fmt.Errorf("health %s/%s has no immutable artifact target", probeType, name)
	}
	for _, pod := range activePods {
		if pod.DeletionTimestamp != nil || !podReady(pod) {
			return workloadHealthEvidence{}, fmt.Errorf("health %s/%s Pod is not Ready", probeType, name)
		}
		for container, containerType := range artifactContainers {
			statuses := pod.Status.ContainerStatuses
			if containerType == "init-container" {
				statuses = pod.Status.InitContainerStatuses
			}
			if err := immutableContainerStatus(statuses, container); err != nil {
				return workloadHealthEvidence{}, fmt.Errorf("health %s/%s: %w", probeType, name, err)
			}
		}
	}
	return workloadHealthEvidence{Kind: kind, Name: name, Desired: desired, Updated: updated, Ready: ready, Available: available, Generation: generation, RetiredPods: retiredPods}, nil
}

type retiredPodHealthEvidence struct {
	PodUID              string            `json:"pod_uid"`
	NodeUID             string            `json:"node_uid,omitempty"`
	NodeResourceVersion string            `json:"node_resource_version,omitempty"`
	NodeSelector        map[string]string `json:"node_selector,omitempty"`
	ReplicaSetUID       string            `json:"replica_set_uid,omitempty"`
	DeploymentUID       string            `json:"deployment_uid,omitempty"`
}

// A completed rolling update may retain draining Pods from a scaled-down
// ReplicaSet. Attribute those Pods to the old revision without counting them
// against the new Ready cohort. A deleting current revision, foreign owner,
// active old ReplicaSet, or unprovable ownership must still fail health.
func (store *KubeStore) deploymentHealthPods(ctx context.Context, pods []corev1.Pod, deployment *appsv1.Deployment) ([]corev1.Pod, []retiredPodHealthEvidence, error) {
	if deployment.UID == "" {
		return pods, nil, nil
	}
	sets := map[string]*appsv1.ReplicaSet{}
	active := make([]corev1.Pod, 0, len(pods))
	retired := []retiredPodHealthEvidence{}
	for _, pod := range pods {
		owner := metav1.GetControllerOf(&pod)
		if pod.DeletionTimestamp == nil || pod.UID == "" || owner == nil || owner.APIVersion != "apps/v1" || owner.Kind != "ReplicaSet" || owner.UID == "" {
			active = append(active, pod)
			continue
		}
		set := sets[owner.Name]
		if set == nil {
			if len(sets) >= 32 {
				return nil, nil, errors.New("draining Pod inventory exceeds bounded ReplicaSet reads")
			}
			var err error
			set, err = store.client.AppsV1().ReplicaSets(deployment.Namespace).Get(ctx, owner.Name, metav1.GetOptions{})
			if err != nil {
				return nil, nil, fmt.Errorf("read draining Pod ReplicaSet: %w", err)
			}
			sets[owner.Name] = set
		}
		oldTemplate, currentTemplate := set.Spec.Template.DeepCopy(), deployment.Spec.Template.DeepCopy()
		delete(oldTemplate.Labels, appsv1.DefaultDeploymentUniqueLabelKey)
		delete(currentTemplate.Labels, appsv1.DefaultDeploymentUniqueLabelKey)
		if set.UID != owner.UID || !metav1.IsControlledBy(set, deployment) || set.Spec.Replicas == nil || *set.Spec.Replicas != 0 || apiequality.Semantic.DeepEqual(oldTemplate, currentTemplate) {
			active = append(active, pod)
			continue
		}
		retired = append(retired, retiredPodHealthEvidence{PodUID: string(pod.UID), ReplicaSetUID: string(set.UID), DeploymentUID: string(deployment.UID)})
	}
	sort.Slice(retired, func(i, j int) bool { return retired[i].PodUID < retired[j].PodUID })
	return active, retired, nil
}

func (store *KubeStore) workloadHealthPods(ctx context.Context, pods []corev1.Pod, daemonSet *appsv1.DaemonSet) ([]corev1.Pod, []retiredPodHealthEvidence, error) {
	return FilterRetiredDaemonSetPods(ctx, store.client, nonTerminalPods(pods), daemonSet)
}

func FilterRetiredDaemonSetPods(ctx context.Context, client kubernetes.Interface, active []corev1.Pod, daemonSet *appsv1.DaemonSet) ([]corev1.Pod, []retiredPodHealthEvidence, error) {
	if daemonSet == nil || daemonSet.UID == "" || len(daemonSet.Spec.Template.Spec.NodeSelector) == 0 {
		return active, nil, nil
	}
	selector := labels.SelectorFromSet(daemonSet.Spec.Template.Spec.NodeSelector)
	nodes := map[string]*corev1.Node{}
	retired := []retiredPodHealthEvidence{}
	retained := make([]corev1.Pod, 0, len(active))
	for _, pod := range active {
		if pod.DeletionTimestamp == nil || pod.UID == "" || pod.Spec.NodeName == "" || !metav1.IsControlledBy(&pod, daemonSet) {
			retained = append(retained, pod)
			continue
		}
		node := nodes[pod.Spec.NodeName]
		if node == nil {
			if len(nodes) >= 32 {
				return nil, nil, errors.New("retired Pod placement exceeds bounded node reads")
			}
			var err error
			node, err = client.CoreV1().Nodes().Get(ctx, pod.Spec.NodeName, metav1.GetOptions{})
			if err != nil || node.UID == "" || node.ResourceVersion == "" {
				return nil, nil, errors.New("retired Pod placement lacks a current identified Node")
			}
			nodes[pod.Spec.NodeName] = node
		}
		if selector.Matches(labels.Set(node.Labels)) {
			retained = append(retained, pod)
			continue
		}
		retired = append(retired, retiredPodHealthEvidence{PodUID: string(pod.UID), NodeUID: string(node.UID), NodeResourceVersion: node.ResourceVersion, NodeSelector: daemonSet.Spec.Template.Spec.NodeSelector})
	}
	sort.Slice(retired, func(left, right int) bool { return retired[left].PodUID < retired[right].PodUID })
	return retained, retired, nil
}

// Evicted and completed pods can remain in Kubernetes after their replacement
// is healthy. They cannot serve traffic. Pending, unknown and terminating live
// pods still participate in the strict inventory/readiness checks.
func nonTerminalPods(pods []corev1.Pod) []corev1.Pod {
	active := make([]corev1.Pod, 0, len(pods))
	for _, pod := range pods {
		if pod.Status.Phase != corev1.PodFailed && pod.Status.Phase != corev1.PodSucceeded {
			active = append(active, pod)
		}
	}
	return active
}

func workloadReleaseIdentity(release declarativerelease.PlanRelease, target declarativerelease.TargetIdentity, kind, name string, annotations, templateAnnotations map[string]string, containers, initContainers []corev1.Container) error {
	if annotations["fugue.pro/production-config-sha"] != target.ConfigSHA || templateAnnotations["fugue.pro/oci-revision"] != target.OCIRevision {
		return fmt.Errorf("health %s/%s %w", kind, name, errMemberIdentity)
	}
	for container, containerType := range artifactTargetContainers(release, kind, name) {
		values := containers
		if containerType == "init-container" {
			values = initContainers
		}
		if err := containerImageMatches(values, container, target.ImageRef); err != nil {
			return fmt.Errorf("health %s/%s: %w", kind, name, err)
		}
	}
	return nil
}

func podTemplateLabelSelector(templateLabels map[string]string) (labels.Selector, error) {
	if len(templateLabels) == 0 {
		return nil, errors.New("Pod template labels are empty")
	}
	return labels.ValidatedSelectorFromSet(labels.Set(templateLabels))
}

func artifactTargetContainers(release declarativerelease.PlanRelease, kind, name string) map[string]string {
	result := map[string]string{}
	for _, artifact := range release.ArtifactTargets {
		if artifact.Kind == kind && artifact.Namespace == release.Workload.Namespace && artifact.Name == name {
			result[artifact.Container] = artifact.ContainerType
		}
	}
	// Older immutable monitor records predate explicit artifactTargets for a
	// single primary workload.  The primary workload identity remains an exact,
	// unambiguous artifact binding and is safe to preserve during migration.
	if len(result) == 0 && release.Workload.Kind == kind && release.Workload.Name == name {
		result[release.Workload.Container] = "container"
	}
	return result
}

func immutableContainerStatus(statuses []corev1.ContainerStatus, name string) error {
	for _, status := range statuses {
		if status.Name == name {
			if status.ImageID == "" {
				return fmt.Errorf("artifact container %s lacks immutable image identity", name)
			}
			return nil
		}
	}
	return fmt.Errorf("artifact container %s status is absent", name)
}

func workloadIdentityMatchesDeployment(workload *appsv1.Deployment, release declarativerelease.PlanRelease, target declarativerelease.TargetIdentity) error {
	if workload == nil || workload.Annotations["fugue.pro/production-config-sha"] != target.ConfigSHA || workload.Spec.Template.Annotations["fugue.pro/oci-revision"] != target.OCIRevision {
		return errDeploymentIdentity
	}
	return containerImageMatches(workload.Spec.Template.Spec.Containers, release.Workload.Container, target.ImageRef)
}

func workloadIdentityMatchesDaemonSet(workload *appsv1.DaemonSet, release declarativerelease.PlanRelease, target declarativerelease.TargetIdentity) error {
	if workload == nil || workload.Annotations["fugue.pro/production-config-sha"] != target.ConfigSHA || workload.Spec.Template.Annotations["fugue.pro/oci-revision"] != target.OCIRevision {
		return errDaemonSetIdentity
	}
	return containerImageMatches(workload.Spec.Template.Spec.Containers, release.Workload.Container, target.ImageRef)
}

func containerImageMatches(containers []corev1.Container, name, image string) error {
	for _, container := range containers {
		if container.Name == name {
			if container.Image != image {
				return errImageIdentity
			}
			return nil
		}
	}
	return errors.New("workload container is absent")
}

func (store *KubeStore) dependencyHealth(ctx context.Context, target TargetConfig, now time.Time) LayerHealth {
	slices, err := store.client.DiscoveryV1().EndpointSlices(target.Namespace).List(ctx, metav1.ListOptions{LabelSelector: discoveryv1.LabelServiceName + "=" + target.DependencyService})
	if err != nil {
		return LayerHealth{State: HealthUnknown, Reason: "read dependency EndpointSlices: " + err.Error(), ObservedAt: now.Format(time.RFC3339Nano)}
	}
	ready := 0
	for _, slice := range slices.Items {
		for _, endpoint := range slice.Endpoints {
			if endpoint.Conditions.Ready != nil && *endpoint.Conditions.Ready {
				ready++
			}
		}
	}
	raw, _ := declarativerelease.CanonicalJSON(map[string]any{"service": target.DependencyService, "ready": ready})
	state, reason := HealthHealthy, ""
	if ready == 0 {
		state, reason = HealthDegraded, "dependency has no Ready endpoint"
	}
	return LayerHealth{State: state, Reason: reason, EvidenceDigest: digest(raw), ObservedAt: now.Format(time.RFC3339Nano)}
}

func (store *KubeStore) routeHealth(ctx context.Context, target TargetConfig, recordDigest string, now time.Time) LayerHealth {
	value, err := store.client.CoreV1().ConfigMaps(target.Namespace).Get(ctx, canaryName(target.Key), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return LayerHealth{State: HealthUnknown, Reason: "independent canary result is absent", ObservedAt: now.Format(time.RFC3339Nano)}
	}
	if err != nil {
		return LayerHealth{State: HealthUnknown, Reason: "read independent canary result: " + err.Error(), ObservedAt: now.Format(time.RFC3339Nano)}
	}
	var result CanaryResult
	if err := decodeStrict([]byte(value.Data["result.json"]), &result); err != nil || result.Key() != target.Key || result.RecordDigest != recordDigest || result.Validate(now) != nil {
		return LayerHealth{State: HealthUnknown, Reason: "independent canary result is stale or invalid", ObservedAt: now.Format(time.RFC3339Nano)}
	}
	return LayerHealth{State: result.State, EvidenceDigest: result.EvidenceDigest, ObservedAt: result.ObservedAt}
}

type failedCandidate struct {
	Candidate  DesiredRelease `json:"candidate"`
	Restored   string         `json:"restoredRecordDigest"`
	Reason     string         `json:"reason"`
	Receipt    string         `json:"rolloutReceiptDigest"`
	Outcome    string         `json:"outcome,omitempty"`
	PlanDigest string         `json:"executionPlanDigest,omitempty"`
	ObservedAt string         `json:"observedAt,omitempty"`
}

func (failure failedCandidate) matches(desired DesiredRelease) bool {
	return failure.Candidate.Key() == desired.Key() && failure.Candidate.Validate() == nil &&
		failure.Candidate.Generation+1 == desired.Generation && failure.Restored == desired.RecordDigest &&
		failure.Candidate.RecordDigest != failure.Restored && digestPattern.MatchString(failure.Receipt) &&
		(failure.Outcome == "" || failure.Outcome == "failed-no-write" || failure.Outcome == "compensated") &&
		(failure.PlanDigest == "" || digestPattern.MatchString(failure.PlanDigest)) &&
		len(failure.Reason) <= 512 && !strings.ContainsAny(failure.Reason, "\r\n\x00")
}

func retainedFailure(data map[string]string, desired DesiredRelease, status ReleaseStatus) *failedCandidate {
	var f failedCandidate
	if desired.Key() != status.Key() || !digestPattern.MatchString(desired.RecordDigest) ||
		status.CurrentRecordDigest != desired.RecordDigest || status.TargetRecordDigest != desired.RecordDigest ||
		decodeStrict([]byte(data["failed-candidate.json"]), &f) != nil || !f.matches(desired) || !validFailureTime(f.ObservedAt, status.ObservedAt) {
		return nil
	}
	return &f
}

func (store *KubeStore) UpdateStatus(ctx context.Context, snapshot Snapshot, status ReleaseStatus) error {
	target := store.targets[snapshot.Key]
	configMaps := store.client.CoreV1().ConfigMaps(target.Namespace)
	raw, err := declarativerelease.CanonicalJSON(status)
	if err != nil {
		return err
	}
	desired := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: statusName(snapshot.Key), Namespace: target.Namespace, Labels: guardianLabels(snapshot.Key)}, Data: map[string]string{"status.json": string(raw)}}
	desired.Data[decisionKey], err = status.decisionData()
	if err != nil {
		return err
	}
	if status.State == StateLKGStable && status.RolloutReceiptDigest != "" && status.CurrentRecordDigest == status.TargetRecordDigest &&
		status.CurrentRecordDigest == snapshot.Record.LKGRecordDigest && snapshot.Record.RecordDigest == snapshot.Desired.RecordDigest && snapshot.Desired.Validate() == nil {
		failure := failedCandidate{Candidate: snapshot.Desired, Restored: status.CurrentRecordDigest, Reason: status.Reason, Receipt: status.RolloutReceiptDigest,
			Outcome: snapshot.failedOutcome, PlanDigest: snapshot.Bundle.Prepared.PlanDigest, ObservedAt: status.ObservedAt}
		encoded, err := declarativerelease.CanonicalJSON(failure)
		if err != nil {
			return err
		}
		desired.Data["failed-candidate.json"] = string(encoded)
	}
	current, err := configMaps.Get(ctx, desired.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		if snapshot.StatusResourceVersion != "" {
			return errors.New("release status disappeared before resourceVersion CAS")
		}
		_, err = configMaps.Create(ctx, desired, metav1.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}
	if current.ResourceVersion != snapshot.StatusResourceVersion {
		return errors.New("release status changed before resourceVersion CAS")
	}
	if desired.Data["failed-candidate.json"] == "" && retainedFailure(current.Data, snapshot.Desired, status) != nil {
		desired.Data["failed-candidate.json"] = current.Data["failed-candidate.json"]
	}
	updated := current.DeepCopy()
	updated.Labels, updated.Data = desired.Labels, desired.Data
	_, err = configMaps.Update(ctx, updated, metav1.UpdateOptions{})
	return err
}

func (store *KubeStore) PutCanaryResult(ctx context.Context, result CanaryResult) error {
	target, exists := store.targets[result.Key()]
	if !exists {
		return errors.New("canary target is not configured")
	}
	raw, err := declarativerelease.CanonicalJSON(result)
	if err != nil {
		return err
	}
	configMaps := store.client.CoreV1().ConfigMaps(target.Namespace)
	desired := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: canaryName(result.Key()), Namespace: target.Namespace, Labels: guardianLabels(result.Key())}, Data: map[string]string{"result.json": string(raw)}}
	current, err := configMaps.Get(ctx, desired.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = configMaps.Create(ctx, desired, metav1.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}
	updated := current.DeepCopy()
	updated.Labels, updated.Data = desired.Labels, desired.Data
	_, err = configMaps.Update(ctx, updated, metav1.UpdateOptions{})
	return err
}

func NewCanaryResult(record ReleaseRecord, state HealthState, evidenceDigest string, observedAt, expiresAt time.Time) (CanaryResult, error) {
	result := CanaryResult{APIVersion: APIVersion, Kind: CanaryResultKind, Component: record.Component, Group: record.Group, RecordDigest: record.RecordDigest, State: state, EvidenceDigest: evidenceDigest, ObservedAt: observedAt.UTC().Format(time.RFC3339Nano), ExpiresAt: expiresAt.UTC().Format(time.RFC3339Nano)}
	raw, err := declarativerelease.CanonicalJSON(result)
	if err != nil {
		return CanaryResult{}, err
	}
	result.ResultDigest = digest(raw)
	if err := result.Validate(observedAt); err != nil {
		return CanaryResult{}, err
	}
	return result, nil
}

func statusName(key Key) string  { return objectName("fugue-release-status", key) }
func canaryName(key Key) string  { return objectName("fugue-canary-result", key) }
func desiredName(key Key) string { return objectName("fugue-desired-release", key) }

func releaseRecordName(key Key, recordDigest string) string {
	suffix := strings.TrimPrefix(recordDigest, "sha256:")
	if len(suffix) > 16 {
		suffix = suffix[:16]
	}
	return objectName("fugue-guardian-record", key) + "-" + suffix
}

func executionSnapshotName(key Key, generation int64) string {
	return fmt.Sprintf("%s-%d", objectName("fugue-guardian-execution", key), generation)
}

func objectName(prefix string, key Key) string {
	name := prefix + "-" + key.Component
	if key.Group != "" {
		name += "-" + key.Group
	}
	return name
}

func guardianLabels(key Key) map[string]string {
	result := map[string]string{"app.kubernetes.io/managed-by": "fugue-release-guardian", "fugue.pro/component": key.Component}
	if key.Group != "" {
		result["fugue.pro/group"] = key.Group
	}
	return result
}

func totalConfigMapBytes(data map[string]string) int {
	total := 0
	for key, value := range data {
		total += len(key) + len(value)
	}
	return total
}

func decodeStrict(raw []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("JSON contains trailing content")
	}
	return nil
}

func derefReplicas(value *int32) int32 {
	if value == nil {
		return 1
	}
	return *value
}

func podReady(pod corev1.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}
