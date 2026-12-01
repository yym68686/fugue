package releaseguardian

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"fugue/internal/declarativerelease"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubenet "k8s.io/apimachinery/pkg/util/net"
)

func retryableKubernetesRead(err error) bool {
	// API error classifiers unwrap StatusErrors. Transport classifiers need
	// their concrete error, which may be behind the read's contextual message.
	for transportErr := err; transportErr != nil; transportErr = errors.Unwrap(transportErr) {
		if kubenet.IsConnectionRefused(transportErr) || kubenet.IsProbableEOF(transportErr) ||
			kubenet.IsHTTP2ConnectionLost(transportErr) || kubenet.IsTimeout(transportErr) {
			return true
		}
	}
	return apierrors.IsTimeout(err) || apierrors.IsServerTimeout(err) ||
		apierrors.IsServiceUnavailable(err) || apierrors.IsTooManyRequests(err)
}

// PublicationPreview is an observation, not an approval, fence, or execution
// receipt. Health and resource versions can change immediately after the read.
type PublicationPreview struct {
	Namespace               string                              `json:"namespace"`
	Record                  ReleaseRecord                       `json:"record"`
	CurrentDesired          DesiredRelease                      `json:"currentDesired"`
	ProposedDesired         DesiredRelease                      `json:"proposedDesired"`
	DesiredResourceVersion  string                              `json:"desiredResourceVersion"`
	CurrentRecordDigest     string                              `json:"currentRecordDigest"`
	RollbackManifestDigest  string                              `json:"rollbackManifestDigest"`
	RollbackMonitorDigest   string                              `json:"rollbackMonitorDigest"`
	ArtifactReceiptDigest   string                              `json:"artifactReceiptDigest"`
	ExecutionPlanDigest     string                              `json:"executionPlanDigest"`
	PrewriteWorkload        declarativerelease.ResourceIdentity `json:"prewriteWorkload"`
	PrewriteResourceVersion string                              `json:"prewriteResourceVersion"`
	Health                  HealthSnapshot                      `json:"health"`
}

type desiredPublication struct {
	preview                    PublicationPreview
	record, execution, desired *corev1.ConfigMap
	bundle                     ExecutionBundle
	monitorComponent           string
	rollbackReceipt            declarativerelease.ArtifactReceipt
}

// PreviewDesired evaluates the same candidate and predecessor rules as
// PublishDesired, without creating any Kubernetes object, including status.
func (store *KubeStore) PreviewDesired(ctx context.Context, key Key, files map[string][]byte) (PublicationPreview, error) {
	publication, err := store.planDesiredPublication(ctx, key, files)
	return publication.preview, err
}

func (store *KubeStore) planDesiredPublication(ctx context.Context, key Key, files map[string][]byte) (desiredPublication, error) {
	return store.planDesiredPublicationFor(ctx, key, files, false)
}

func (store *KubeStore) planDesiredPublicationFor(ctx context.Context, key Key, files map[string][]byte, native bool) (desiredPublication, error) {
	if store == nil || store.client == nil {
		return desiredPublication{}, errors.New("release Guardian store is unavailable")
	}
	target, exists := store.targets[key]
	if !exists {
		return desiredPublication{}, errors.New("release Guardian target is not configured")
	}
	snapshot, err := store.Load(ctx, key)
	if err != nil {
		return desiredPublication{}, err
	}
	if err := snapshot.Validate(store.now().UTC()); err != nil {
		return desiredPublication{}, err
	}
	bundle, err := DecodeExecutionBundle(files, key)
	if err != nil {
		return desiredPublication{}, err
	}
	stableRecord, stableMonitor, err := canonicalStableReleaseRecord(key, snapshot.CurrentMonitorData)
	if err != nil {
		return desiredPublication{}, err
	}
	eligible := publishDesiredEligible(snapshot, bundle, stableRecord)
	if !eligible && snapshot.Record.LKGRecordDigest != stableRecord.RecordDigest {
		equivalent, equivalentErr := store.immutableHistoricalLKGRecordAliasesStable(ctx, target, snapshot.Record.LKGRecordDigest, stableRecord)
		if equivalentErr != nil {
			return desiredPublication{}, equivalentErr
		}
		eligible = equivalent && runtimeDriftedDesiredEdgeRecoveryEligibleWithStableBinding(snapshot, bundle, stableRecord, true)
	}
	if !eligible {
		return desiredPublication{}, errors.New("current component is not a healthy settled release")
	}
	rollbackDigest := digest(bundle.LKG)
	lkgMatchesStable := rollbackDigest == stableMonitor.ForwardManifestDigest
	if len(bundle.Release.RuntimeResourcesFromForward) > 0 && strings.TrimSpace(snapshot.CurrentMonitorData["forward.json"]) != "" {
		var compareErr error
		lkgMatchesStable, compareErr = declarativerelease.ResourceSetsEquivalentExceptRuntimeResources(
			bundle.LKG, []byte(snapshot.CurrentMonitorData["forward.json"]), bundle.Release.RuntimeResourcesFromForward,
		)
		if compareErr != nil {
			return desiredPublication{}, fmt.Errorf("compare Guardian LKG runtime resource recovery: %w", compareErr)
		}
	}
	if !bundle.Prepared.LKG.Present || bundle.Release.ExpectedPreviousConfigSHA != stableMonitor.ConfigSHA ||
		bundle.Release.ExpectedPreviousManifestSHA != stableMonitor.ConfigSHA ||
		bundle.Release.ExpectedPreviousOCIRevision != stableMonitor.ConfigSHA ||
		bundle.Release.ExpectedPreviousImageDigest != stableRecord.ImageDigest ||
		!lkgMatchesStable {
		return desiredPublication{}, errors.New("Guardian candidate LKG is not the exact current stable release")
	}
	predecessorDigest := stableRecord.RecordDigest
	var rollbackReceipt declarativerelease.ArtifactReceipt
	if native {
		predecessorDigest, err = nativePublicationPredecessor(snapshot, stableRecord)
		if err != nil {
			return desiredPublication{}, err
		}
		rollbackReceipt, err = declarativerelease.DecodeArtifactReceipt(strings.NewReader(snapshot.CurrentMonitorData["artifact-receipt.json"]))
		if err != nil || rollbackReceipt.ImmutableRef != bundle.Prepared.LKG.ImageRef || rollbackReceipt.OCIRevision != bundle.Prepared.LKG.OCIRevision {
			return desiredPublication{}, errors.New("native rollback artifact differs from the verified stable monitor")
		}
	}
	record, err := bundle.ReleaseRecord(key, predecessorDigest)
	if err != nil {
		return desiredPublication{}, err
	}
	recordRaw, err := declarativerelease.CanonicalJSON(record)
	if err != nil {
		return desiredPublication{}, err
	}
	data := make(map[string]string, len(bundle.Files)+2)
	for name, value := range bundle.Files {
		data[name] = string(value)
	}
	data["guardian-record.json"] = string(recordRaw)
	data["lkg-monitor-record-digest"] = stableMonitor.RecordDigest
	if totalConfigMapBytes(data) > maxRecordBytes {
		return desiredPublication{}, errors.New("Guardian release record exceeds the bounded ConfigMap size")
	}
	immutable := true
	recordMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: releaseRecordName(key, record.RecordDigest), Namespace: target.Namespace, Labels: guardianLabels(key)},
		Immutable:  &immutable, Data: data,
	}
	next := DesiredRelease{
		APIVersion: APIVersion, Kind: DesiredReleaseKind, Component: key.Component, Group: key.Group,
		RecordDigest: record.RecordDigest, Generation: snapshot.Desired.Generation + 1,
	}
	if err := next.Validate(); err != nil {
		return desiredPublication{}, err
	}
	executionData := map[string]string{
		"execution-plan.json": string(bundle.Files["execution-plan.json"]),
		"record-digest":       record.RecordDigest,
	}
	if totalConfigMapBytes(executionData) > maxRecordBytes {
		return desiredPublication{}, errors.New("Guardian execution snapshot exceeds the bounded ConfigMap size")
	}
	executionMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: executionSnapshotName(key, next.Generation), Namespace: target.Namespace, Labels: guardianLabels(key)},
		Immutable:  &immutable,
		Data:       executionData,
	}
	raw, err := declarativerelease.CanonicalJSON(next)
	if err != nil {
		return desiredPublication{}, err
	}
	desiredMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: desiredName(key), Namespace: target.Namespace, Labels: guardianLabels(key)},
		Data:       map[string]string{"desired.json": string(raw)},
	}
	return desiredPublication{
		preview: PublicationPreview{
			Namespace: target.Namespace, Record: record, CurrentDesired: snapshot.Desired, ProposedDesired: next,
			DesiredResourceVersion: snapshot.DesiredResourceVersion, CurrentRecordDigest: snapshot.CurrentRecordDigest,
			RollbackManifestDigest: rollbackDigest, RollbackMonitorDigest: stableMonitor.RecordDigest,
			ArtifactReceiptDigest: bundle.Artifact.ReceiptDigest, ExecutionPlanDigest: bundle.Prepared.PlanDigest,
			PrewriteWorkload: bundle.Prepared.Prewrite.Primary, PrewriteResourceVersion: bundle.Prepared.Prewrite.ResourceVersion,
			Health: snapshot.Health,
		},
		record: recordMap, execution: executionMap, desired: desiredMap, bundle: bundle, monitorComponent: target.MonitorComponent,
		rollbackReceipt: rollbackReceipt,
	}, nil
}

func nativePublicationPredecessor(snapshot Snapshot, canonical ReleaseRecord) (string, error) {
	if snapshot.DesiredRecordMissing || snapshot.CurrentRecordDigest != snapshot.Desired.RecordDigest ||
		snapshot.Record.RecordDigest != snapshot.CurrentRecordDigest ||
		!allLayersHealthy(snapshot.Health) || !SameCommittedReleaseTarget(snapshot.Record, canonical) {
		return "", errors.New("native release requires an independently verified, healthy and settled Guardian predecessor")
	}
	// After a rollout the stable monitor derives a canonical record with a
	// different envelope digest from the retained DesiredRelease. Keep the
	// ledger's actual verified release identity, but only when it names the
	// exact same serving image, manifest and health contract as that monitor.
	return snapshot.CurrentRecordDigest, nil
}

// PublishDesired persists one immutable target and advances only its
// component/group DesiredRelease pointer with a Kubernetes ResourceVersion
// CAS. It never writes a workload.
func (store *KubeStore) PublishDesired(ctx context.Context, key Key, files map[string][]byte) (ReleaseRecord, DesiredRelease, error) {
	publication, err := store.planDesiredPublication(ctx, key, files)
	if err != nil {
		return ReleaseRecord{}, DesiredRelease{}, err
	}
	return store.commitDesiredPublication(ctx, key, publication, nil, nil)
}

func (store *KubeStore) commitDesiredPublication(ctx context.Context, key Key, publication desiredPublication, writer configMapPublicationWriter, recheck func(context.Context) error) (ReleaseRecord, DesiredRelease, error) {
	preview := publication.preview
	record, next := preview.Record, preview.ProposedDesired
	recordMap, executionMap, desiredMap := publication.record, publication.execution, publication.desired
	configMaps := store.client.CoreV1().ConfigMaps(preview.Namespace)
	if writer == nil {
		if recheck != nil {
			return ReleaseRecord{}, DesiredRelease{}, errors.New("native publication has no single-attempt writer")
		}
		writer = configMaps
	}
	readPointer := func() (*corev1.ConfigMap, error) {
		current, err := configMaps.Get(ctx, desiredMap.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) && preview.DesiredResourceVersion == "" {
			return nil, nil
		}
		if err != nil {
			return nil, fmt.Errorf("read DesiredRelease before CAS: %w", err)
		}
		var observed DesiredRelease
		if current.ResourceVersion != preview.DesiredResourceVersion ||
			decodeStrict([]byte(current.Data["desired.json"]), &observed) != nil || observed != preview.CurrentDesired {
			return nil, errors.New("DesiredRelease changed before resourceVersion CAS")
		}
		if recheck == nil && hasNativePublicationMarker(current.Annotations) {
			return nil, errors.New("marked native Guardian release cannot use the legacy publisher")
		}
		return current, nil
	}
	if _, err := readPointer(); err != nil {
		return ReleaseRecord{}, DesiredRelease{}, err
	}
	checkWrite := func() error {
		if recheck != nil {
			return recheck(ctx)
		}
		return nil
	}
	if err := checkWrite(); err != nil {
		return ReleaseRecord{}, DesiredRelease{}, err
	}
	created, createErr := writer.Create(ctx, recordMap, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(createErr) {
		created, createErr = configMaps.Get(ctx, recordMap.Name, metav1.GetOptions{})
		if createErr == nil && !immutableReleaseRecordMatches(created, recordMap, key, record) {
			createErr = errors.New("existing immutable Guardian release record differs from the candidate")
		}
	}
	if createErr != nil {
		return ReleaseRecord{}, DesiredRelease{}, fmt.Errorf("persist immutable Guardian release record: %w", createErr)
	}
	if err := checkWrite(); err != nil {
		return ReleaseRecord{}, DesiredRelease{}, err
	}
	executionCreated, executionErr := writer.Create(ctx, executionMap, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(executionErr) {
		executionCreated, executionErr = configMaps.Get(ctx, executionMap.Name, metav1.GetOptions{})
		if executionErr == nil && (executionCreated.Immutable == nil || !*executionCreated.Immutable ||
			!stringMapEqual(executionCreated.Labels, executionMap.Labels) || !stringMapEqual(executionCreated.Data, executionMap.Data)) {
			executionErr = errors.New("existing immutable Guardian execution snapshot differs from the candidate")
		}
	}
	if executionErr != nil {
		return ReleaseRecord{}, DesiredRelease{}, fmt.Errorf("persist immutable Guardian execution snapshot: %w", executionErr)
	}
	current, err := readPointer()
	if err != nil {
		return ReleaseRecord{}, DesiredRelease{}, err
	}
	if err := checkWrite(); err != nil {
		return ReleaseRecord{}, DesiredRelease{}, err
	}
	if current == nil {
		_, err = writer.Create(ctx, desiredMap, metav1.CreateOptions{})
	} else {
		updated := current.DeepCopy()
		updated.Labels, updated.Data = desiredMap.Labels, desiredMap.Data
		for name, value := range desiredMap.Annotations {
			if updated.Annotations == nil {
				updated.Annotations = make(map[string]string, len(desiredMap.Annotations))
			}
			updated.Annotations[name] = value
		}
		_, err = writer.Update(ctx, updated, metav1.UpdateOptions{})
	}
	if err != nil {
		return ReleaseRecord{}, DesiredRelease{}, fmt.Errorf("advance DesiredRelease with resourceVersion CAS: %w", err)
	}
	return record, next, nil
}

type configMapPublicationWriter interface {
	Create(context.Context, *corev1.ConfigMap, metav1.CreateOptions) (*corev1.ConfigMap, error)
	Update(context.Context, *corev1.ConfigMap, metav1.UpdateOptions) (*corev1.ConfigMap, error)
}

func canonicalStableReleaseRecord(key Key, data map[string]string) (ReleaseRecord, declarativerelease.MonitorRecord, error) {
	plan, artifact, prepared, monitor, _, _, err := decodeStableRecord(data)
	release, found := releaseForComponent(plan, key.Component)
	if err != nil || !found || prepared.Component != key.Component || monitor.Component != key.Component {
		return ReleaseRecord{}, declarativerelease.MonitorRecord{}, errors.New("current stable monitor record is invalid")
	}
	healthRaw, err := declarativerelease.CanonicalJSON(release.Health)
	if err != nil {
		return ReleaseRecord{}, declarativerelease.MonitorRecord{}, err
	}
	record, err := NewReleaseRecord(key, prepared.ConfigSHA, artifact.TopDigest, monitor.ForwardManifestDigest, monitor.RecordDigest, digest(healthRaw))
	if err != nil {
		return ReleaseRecord{}, declarativerelease.MonitorRecord{}, err
	}
	return record, monitor, nil
}

func publishDesiredEligible(snapshot Snapshot, bundle ExecutionBundle, stableRecord ReleaseRecord) bool {
	settled := snapshot.CurrentRecordDigest == snapshot.Desired.RecordDigest
	if settled && snapshot.Health.Local.State == HealthHealthy && snapshot.Health.Dependency.State == HealthHealthy && snapshot.Health.Route.State == HealthHealthy {
		return true
	}
	// A queued candidate has not touched the workload. A reviewed
	// successor may replace that exact desired record and retained LKG.
	// PublishDesired verifies the byte-exact rollback manifest before CAS.
	if WaitingForWorkerDrain(snapshot) && bundle.Release.Transition != nil && bundle.Release.Transition.EdgeGroupAB != nil &&
		bundle.Release.Transition.EdgeGroupAB.GroupID == snapshot.Bundle.Release.Transition.EdgeGroupAB.GroupID &&
		bundle.Release.ComponentID == snapshot.Key.Component && bundle.Release.SupersedesFailedConfigSHA == snapshot.Record.ConfigSHA &&
		bundle.Release.ExpectedPreviousPresent && snapshot.CurrentRecordDigest == stableRecord.RecordDigest &&
		bundle.Release.ExpectedPreviousConfigSHA == stableRecord.ConfigSHA && bundle.Release.ExpectedPreviousImageDigest == stableRecord.ImageDigest &&
		snapshot.Health.Dependency.State == HealthHealthy && snapshot.Health.Route.State == HealthHealthy {
		return true
	}
	return degradedPredecessorPublishEligible(snapshot, bundle) ||
		degradedEdgeRouteRecoveryEligible(snapshot, bundle) ||
		orphanedDesiredEdgeRecoveryEligible(snapshot, bundle, stableRecord) ||
		runtimeDriftedDesiredEdgeRecoveryEligible(snapshot, bundle, stableRecord) ||
		fencedDesiredReplacementEligible(snapshot, bundle, stableRecord) ||
		failedDesiredReplacementEligible(snapshot, bundle, stableRecord)
}

// runtimeDriftedDesiredEdgeRecoveryEligible handles an Edge A/B group whose
// serving runtime was repaired outside Guardian after a failed DesiredRelease.
// The successor remains anchored to the immutable stable LKG, while its exact
// prewrite CAS and the edge transition's Front/Worker authority witness prove
// the live runtime before any workload or traffic mutation.
func runtimeDriftedDesiredEdgeRecoveryEligible(snapshot Snapshot, bundle ExecutionBundle, stableRecord ReleaseRecord) bool {
	return runtimeDriftedDesiredEdgeRecoveryEligibleWithStableBinding(
		snapshot, bundle, stableRecord, snapshot.Record.LKGRecordDigest == stableRecord.RecordDigest,
	)
}

func runtimeDriftedDesiredEdgeRecoveryEligibleWithStableBinding(snapshot Snapshot, bundle ExecutionBundle, stableRecord ReleaseRecord, stableLKGRecordEquivalent bool) bool {
	previous := snapshot.PreviousStatus
	prepared, release := bundle.Prepared, bundle.Release
	if !snapshot.Managed || previous == nil || previous.Key() != snapshot.Key ||
		previous.State != StateRecoveryRequired || previous.RolloutReceiptDigest != "" || previous.RollbackReceiptDigest != "" ||
		!strings.HasPrefix(previous.Reason, "desired rollout is fenced because the current component is degraded") ||
		snapshot.Health.Local.State != HealthDegraded || snapshot.Health.Dependency.State != HealthHealthy || snapshot.Health.Route.State != HealthHealthy ||
		stableRecord.Key() != snapshot.Key || snapshot.Record.Key() != snapshot.Key || !stableLKGRecordEquivalent ||
		snapshot.CurrentRecordDigest != stableRecord.RecordDigest || snapshot.LastSuccessfulLKG != stableRecord.RecordDigest ||
		snapshot.Desired.RecordDigest != snapshot.Record.RecordDigest || previous.CurrentRecordDigest != snapshot.CurrentRecordDigest ||
		previous.TargetRecordDigest != snapshot.Desired.RecordDigest || previous.LastSuccessfulLKG != snapshot.CurrentRecordDigest ||
		!prepared.DegradedPredecessor || !prepared.DegradedRoute || prepared.Component != snapshot.Key.Component ||
		release.Transition == nil || release.Transition.Type != "edge-group-ab" || release.Transition.EdgeGroupAB == nil ||
		release.SupersedesFailedConfigSHA == "" || release.SupersedesFailedConfigSHA != snapshot.Record.ConfigSHA ||
		!release.ExpectedPreviousPresent || release.ExpectedPreviousConfigSHA != stableRecord.ConfigSHA ||
		release.ExpectedPreviousManifestSHA != stableRecord.ConfigSHA || release.ExpectedPreviousOCIRevision != stableRecord.ConfigSHA ||
		release.ExpectedPreviousImageDigest != stableRecord.ImageDigest {
		return false
	}
	return prepared.Prewrite.ValidateDegradedPredecessor(release) == nil && prepared.LKG.Present &&
		prepared.LKG.ConfigSHA == stableRecord.ConfigSHA && prepared.LKG.ManifestSHA == stableRecord.ConfigSHA &&
		prepared.LKG.OCIRevision == stableRecord.ConfigSHA &&
		prepared.LKG.ImageRef == release.Artifact.Repository+"@"+stableRecord.ImageDigest
}

// A stable monitor can re-derive a ReleaseRecord after compensation while an
// older failed DesiredRelease still names the prior immutable record alias.
// Accept that lineage only when the historical ConfigMap is immutable, its
// complete execution bundle re-derives its envelope, and every serving target
// and health-contract binding equals the current canonical stable record. The
// new candidate still uses stableRecord.RecordDigest as its direct LKG.
func (store *KubeStore) immutableHistoricalLKGRecordAliasesStable(ctx context.Context, target TargetConfig, recordDigest string, stableRecord ReleaseRecord) (bool, error) {
	if !digestPattern.MatchString(recordDigest) || stableRecord.Validate() != nil || stableRecord.Key() != target.Key {
		return false, nil
	}
	value, err := store.client.CoreV1().ConfigMaps(target.Namespace).Get(ctx, releaseRecordName(target.Key, recordDigest), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read historical Guardian LKG record: %w", err)
	}
	if value.Immutable == nil || !*value.Immutable || totalConfigMapBytes(value.Data) > maxRecordBytes ||
		!stringMapEqual(value.Labels, guardianLabels(target.Key)) {
		return false, nil
	}
	var historical ReleaseRecord
	if decodeStrict([]byte(value.Data["guardian-record.json"]), &historical) != nil || historical.Validate() != nil ||
		historical.Key() != target.Key || historical.RecordDigest != recordDigest {
		return false, nil
	}
	files, err := executionFilesFromStrings(value.Data)
	if err != nil {
		return false, nil
	}
	bundle, err := DecodeExecutionBundle(files, target.Key)
	if err != nil {
		return false, nil
	}
	bound, err := bundle.ReleaseRecord(target.Key, historical.LKGRecordDigest)
	if err != nil || bound != historical {
		return false, nil
	}
	return historical.ConfigSHA == stableRecord.ConfigSHA && historical.ImageDigest == stableRecord.ImageDigest &&
		historical.ManifestDigest == stableRecord.ManifestDigest && historical.HealthContractDigest == stableRecord.HealthContractDigest, nil
}

// orphanedDesiredEdgeRecoveryEligible admits only a signed Edge A/B successor
// when DesiredRelease points at a pruned/missing candidate. The stable monitor
// remains the exact LKG anchor; the successor must carry an explicit failed
// config supersession and a degraded-predecessor execution plan before
// Guardian advances the pointer again.
func orphanedDesiredEdgeRecoveryEligible(snapshot Snapshot, bundle ExecutionBundle, stableRecord ReleaseRecord) bool {
	prepared, release := bundle.Prepared, bundle.Release
	return snapshot.Managed && snapshot.DesiredRecordMissing && knownDegradedHealth(snapshot.Health) &&
		stableRecord.Key() == snapshot.Key && snapshot.Record.Key() == snapshot.Key &&
		snapshot.CurrentRecordDigest == stableRecord.RecordDigest &&
		snapshot.LastSuccessfulLKG == stableRecord.RecordDigest &&
		prepared.DegradedPredecessor && prepared.DegradedRoute && prepared.Component == snapshot.Key.Component &&
		release.Transition != nil && release.Transition.Type == "edge-group-ab" && release.Transition.EdgeGroupAB != nil &&
		release.SupersedesFailedConfigSHA != "" && release.ExpectedPreviousPresent &&
		release.ExpectedPreviousConfigSHA == stableRecord.ConfigSHA &&
		release.ExpectedPreviousManifestSHA == stableRecord.ConfigSHA &&
		release.ExpectedPreviousOCIRevision == stableRecord.ConfigSHA &&
		release.ExpectedPreviousImageDigest == stableRecord.ImageDigest && prepared.LKG.Present &&
		prepared.LKG.ConfigSHA == stableRecord.ConfigSHA && prepared.LKG.ManifestSHA == stableRecord.ConfigSHA &&
		prepared.LKG.OCIRevision == stableRecord.ConfigSHA &&
		prepared.LKG.ImageRef == release.Artifact.Repository+"@"+stableRecord.ImageDigest
}

// A degraded predecessor retry is admitted only when the immutable candidate
// and every mutable Guardian pointer still bind the same current LKG. The
// recorded prewrite plan remains the workload CAS authority during rollout.
func degradedPredecessorPublishEligible(snapshot Snapshot, bundle ExecutionBundle) bool {
	if !knownDegradedHealth(snapshot.Health) {
		return false
	}
	prepared, release := bundle.Prepared, bundle.Release
	return snapshot.Managed && prepared.DegradedPredecessor && prepared.Component == snapshot.Key.Component &&
		prepared.ConfigSHA == prepared.Forward.ConfigSHA && snapshot.Record.Key() == snapshot.Key &&
		snapshot.CurrentRecordDigest == snapshot.Record.RecordDigest && snapshot.Desired.RecordDigest == snapshot.Record.RecordDigest &&
		snapshot.LastSuccessfulLKG == snapshot.Record.RecordDigest && release.ExpectedPreviousPresent &&
		release.ExpectedPreviousConfigSHA == snapshot.Record.ConfigSHA && release.ExpectedPreviousManifestSHA == snapshot.Record.ConfigSHA &&
		release.ExpectedPreviousOCIRevision == snapshot.Record.ConfigSHA && release.ExpectedPreviousImageDigest == snapshot.Record.ImageDigest &&
		prepared.LKG.Present && prepared.LKG.ConfigSHA == snapshot.Record.ConfigSHA &&
		prepared.LKG.ManifestSHA == snapshot.Record.ConfigSHA && prepared.LKG.OCIRevision == snapshot.Record.ConfigSHA &&
		prepared.LKG.ImageRef == release.Artifact.Repository+"@"+snapshot.Record.ImageDigest
}

func fencedDesiredReplacementEligible(snapshot Snapshot, bundle ExecutionBundle, stableRecord ReleaseRecord) bool {
	previous := snapshot.PreviousStatus
	prepared, release := bundle.Prepared, bundle.Release
	if !knownDegradedHealth(snapshot.Health) || previous == nil || previous.Key() != snapshot.Key ||
		previous.RolloutReceiptDigest != "" || previous.RollbackReceiptDigest != "" {
		return false
	}
	supersededDesired := release.SupersedesFailedConfigSHA != "" && release.SupersedesFailedConfigSHA == snapshot.Record.ConfigSHA &&
		prepared.Prewrite.MatchesSupersededFailedAtom(release) &&
		prepared.Prewrite.ImageRef == release.Artifact.Repository+"@"+snapshot.Record.ImageDigest
	dependencyFenced := previous.State == StateDegraded &&
		strings.HasPrefix(previous.Reason, "desired rollout is fenced because the current release dependencies are degraded") &&
		(release.RetrySameLKG || supersededDesired)
	componentFenced := previous.State == StateRecoveryRequired &&
		strings.HasPrefix(previous.Reason, "desired rollout is fenced because the current component is degraded") && supersededDesired
	if !dependencyFenced && !componentFenced {
		return false
	}
	return snapshot.Managed && stableRecord.Key() == snapshot.Key && prepared.DegradedPredecessor && prepared.Component == snapshot.Key.Component &&
		prepared.ConfigSHA == prepared.Forward.ConfigSHA && snapshot.Desired.RecordDigest == snapshot.Record.RecordDigest &&
		snapshot.CurrentRecordDigest != snapshot.Desired.RecordDigest && snapshot.CurrentRecordDigest == stableRecord.RecordDigest &&
		snapshot.LastSuccessfulLKG == stableRecord.RecordDigest && previous.CurrentRecordDigest == snapshot.CurrentRecordDigest &&
		previous.TargetRecordDigest == snapshot.Desired.RecordDigest && previous.LastSuccessfulLKG == snapshot.CurrentRecordDigest &&
		release.ExpectedPreviousPresent && release.ExpectedPreviousConfigSHA == stableRecord.ConfigSHA &&
		release.ExpectedPreviousManifestSHA == stableRecord.ConfigSHA && release.ExpectedPreviousOCIRevision == stableRecord.ConfigSHA &&
		release.ExpectedPreviousImageDigest == stableRecord.ImageDigest && prepared.LKG.Present &&
		prepared.LKG.ConfigSHA == stableRecord.ConfigSHA && prepared.LKG.ManifestSHA == stableRecord.ConfigSHA &&
		prepared.LKG.OCIRevision == stableRecord.ConfigSHA && prepared.LKG.ImageRef == release.Artifact.Repository+"@"+stableRecord.ImageDigest
}

// A failed DesiredRelease may remain fenced after its executor restored the
// exact LKG but could not prove route health. A successor is admitted only
// when the failed target, rollout receipt, current LKG, and immutable rollback
// target all agree and the intent explicitly supersedes that failed config.
func failedDesiredReplacementEligible(snapshot Snapshot, bundle ExecutionBundle, stableRecord ReleaseRecord) bool {
	previous := snapshot.PreviousStatus
	prepared, release := bundle.Prepared, bundle.Release
	if !knownDegradedHealth(snapshot.Health) || previous == nil || previous.Key() != snapshot.Key ||
		previous.State != StateRecoveryRequired || previous.RolloutReceiptDigest == "" || previous.RollbackReceiptDigest != "" ||
		!unprovenLKGReason(previous.Reason) {
		return false
	}
	supersededDesired := release.SupersedesFailedConfigSHA != "" &&
		release.SupersedesFailedConfigSHA == snapshot.Record.ConfigSHA &&
		snapshot.Record.LKGRecordDigest == stableRecord.RecordDigest
	if !supersededDesired {
		return false
	}
	return snapshot.Managed && stableRecord.Key() == snapshot.Key && snapshot.Record.Key() == snapshot.Key &&
		prepared.DegradedPredecessor && prepared.Component == snapshot.Key.Component &&
		prepared.ConfigSHA == prepared.Forward.ConfigSHA && snapshot.Desired.RecordDigest == snapshot.Record.RecordDigest &&
		snapshot.CurrentRecordDigest != snapshot.Desired.RecordDigest && snapshot.CurrentRecordDigest == stableRecord.RecordDigest &&
		snapshot.LastSuccessfulLKG == stableRecord.RecordDigest && previous.CurrentRecordDigest == snapshot.CurrentRecordDigest &&
		previous.TargetRecordDigest == snapshot.Desired.RecordDigest && previous.LastSuccessfulLKG == snapshot.CurrentRecordDigest &&
		release.ExpectedPreviousPresent && release.ExpectedPreviousConfigSHA == stableRecord.ConfigSHA &&
		release.ExpectedPreviousManifestSHA == stableRecord.ConfigSHA && release.ExpectedPreviousOCIRevision == stableRecord.ConfigSHA &&
		release.ExpectedPreviousImageDigest == stableRecord.ImageDigest && prepared.LKG.Present &&
		prepared.LKG.ConfigSHA == stableRecord.ConfigSHA && prepared.LKG.ManifestSHA == stableRecord.ConfigSHA &&
		prepared.LKG.OCIRevision == stableRecord.ConfigSHA && prepared.LKG.ImageRef == release.Artifact.Repository+"@"+stableRecord.ImageDigest
}

func unprovenLKGReason(reason string) bool {
	return reason == "lkg-unproven" || strings.HasPrefix(reason, "lkg-unproven: ") ||
		strings.HasPrefix(reason, "failed candidate is fenced while LKG health awaits complete evidence") ||
		strings.HasPrefix(reason, "rollout result is unknown:")
}

func knownDegradedHealth(health HealthSnapshot) bool {
	return health.Local.State != HealthUnknown && health.Dependency.State != HealthUnknown && health.Route.State != HealthUnknown &&
		(health.Local.State == HealthDegraded || health.Dependency.State == HealthDegraded || health.Route.State == HealthDegraded)
}

func immutableReleaseRecordMatches(observed, expected *corev1.ConfigMap, key Key, record ReleaseRecord) bool {
	if observed == nil || expected == nil || observed.Immutable == nil || !*observed.Immutable ||
		!stringMapEqual(observed.Labels, expected.Labels) {
		return false
	}
	observedStable := make(map[string]string, len(observed.Data))
	expectedStable := make(map[string]string, len(expected.Data))
	for name, value := range observed.Data {
		if name != "execution-plan.json" {
			observedStable[name] = value
		}
	}
	for name, value := range expected.Data {
		if name != "execution-plan.json" {
			expectedStable[name] = value
		}
	}
	if !stringMapEqual(observedStable, expectedStable) {
		return false
	}
	files, err := executionFilesFromStrings(observed.Data)
	if err != nil {
		return false
	}
	bundle, err := DecodeExecutionBundle(files, key)
	if err != nil {
		return false
	}
	bound, err := bundle.ReleaseRecord(key, record.LKGRecordDigest)
	return err == nil && bound == record
}

func (store *KubeStore) WaitForTerminal(ctx context.Context, key Key, expected DesiredRelease, interval time.Duration) (ReleaseStatus, error) {
	if expected.Validate() != nil || expected.Key() != key || interval < time.Second || interval > 30*time.Second {
		return ReleaseStatus{}, errors.New("Guardian terminal wait configuration is invalid")
	}
	target, exists := store.targets[key]
	if !exists {
		return ReleaseStatus{}, errors.New("release Guardian target is not configured")
	}
	started := store.now().UTC().Add(-interval)
	var drainWait ReleaseStatus
	var statusReadErr error
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		value, err := store.client.CoreV1().ConfigMaps(target.Namespace).Get(ctx, statusName(key), metav1.GetOptions{})
		if err == nil {
			statusReadErr = nil
			var status ReleaseStatus
			if decodeStrict([]byte(value.Data["status.json"]), &status) == nil && status.Key() == key && status.Validate(store.now().UTC()) == nil {
				observedAt, _ := time.Parse(time.RFC3339Nano, status.ObservedAt)
				if !observedAt.Before(started) {
					drainWait = ReleaseStatus{}
					switch status.State {
					case StateRolloutPending:
						if status.TargetRecordDigest == expected.RecordDigest && status.WorkerDrainPlanDigest != "" {
							drainWait = status
						}
					case StateStable:
						if status.TargetRecordDigest == expected.RecordDigest && status.CurrentRecordDigest == expected.RecordDigest {
							return status, nil
						}
						if store.restoredExpectedLKG(ctx, target, key, expected, status) {
							return status, errors.New("Guardian release restored its LKG; the healthy LKG superseded the candidate")
						}
					case StateDegraded:
						if degradedRouteTargetTerminal(status, expected) {
							return status, nil
						}
					case StateRecoveryRequired:
						// A committed target can briefly lack continuous health
						// evidence while old Pods disappear and its independent
						// canary catches up. Keep waiting for a defined terminal
						// result within the caller's deadline. A candidate
						// that has not become the LKG still fails immediately.
						if status.TargetRecordDigest == expected.RecordDigest &&
							(status.CurrentRecordDigest != expected.RecordDigest || status.LastSuccessfulLKG != expected.RecordDigest) {
							return status, fmt.Errorf("Guardian release ended in %s: %s", status.State, status.Reason)
						}
					case StateLKGStable:
						if store.restoredExpectedLKG(ctx, target, key, expected, status) {
							return status, fmt.Errorf("Guardian release restored its LKG: %s", status.Reason)
						}
						if status.RolloutReceiptDigest != "" && status.TargetRecordDigest == status.CurrentRecordDigest && status.TargetRecordDigest != expected.RecordDigest {
							current, getErr := store.client.CoreV1().ConfigMaps(target.Namespace).Get(ctx, desiredName(key), metav1.GetOptions{})
							var desired DesiredRelease
							if getErr == nil && decodeStrict([]byte(current.Data["desired.json"]), &desired) == nil && desired.Validate() == nil &&
								desired.Generation == expected.Generation+1 && desired.RecordDigest == status.TargetRecordDigest {
								return status, fmt.Errorf("Guardian release restored its LKG: %s", status.Reason)
							}
						}
					}
				}
			}
		} else if ctx.Err() == nil {
			switch {
			case apierrors.IsNotFound(err):
				statusReadErr = nil
			case retryableKubernetesRead(err):
				// DesiredRelease was already published. Retry the read within
				// this wait instead of treating a transport failure as a rollout result.
				statusReadErr = err
			default:
				return ReleaseStatus{}, err
			}
		}
		select {
		case <-ctx.Done():
			if drainWait.StatusDigest != "" {
				return drainWait, fmt.Errorf("Guardian retained the desired Worker while connections drain: %w", ctx.Err())
			}
			if statusReadErr != nil {
				return ReleaseStatus{}, fmt.Errorf("Guardian terminal status unavailable: %w (last read: %v)", ctx.Err(), statusReadErr)
			}
			return ReleaseStatus{}, ctx.Err()
		case <-ticker.C:
		}
	}
}

// Continuous reconciliation can replace the short-lived rollback receipt with
// an ordinary healthy status before CI polls it. Prove rollback from the exact
// immutable candidate's LKG and the consecutive DesiredRelease CAS instead.
func (store *KubeStore) restoredExpectedLKG(ctx context.Context, target TargetConfig, key Key, expected DesiredRelease, status ReleaseStatus) bool {
	if status.CurrentRecordDigest != status.TargetRecordDigest || status.CurrentRecordDigest == expected.RecordDigest {
		return false
	}
	current, err := store.client.CoreV1().ConfigMaps(target.Namespace).Get(ctx, desiredName(key), metav1.GetOptions{})
	var desired DesiredRelease
	if err != nil || decodeStrict([]byte(current.Data["desired.json"]), &desired) != nil || desired.Validate() != nil || desired.Key() != key ||
		desired.Generation != expected.Generation+1 || desired.RecordDigest != status.CurrentRecordDigest {
		return false
	}
	candidate, err := store.client.CoreV1().ConfigMaps(target.Namespace).Get(ctx, releaseRecordName(key, expected.RecordDigest), metav1.GetOptions{})
	var record ReleaseRecord
	return err == nil && candidate.Immutable != nil && *candidate.Immutable &&
		decodeStrict([]byte(candidate.Data["guardian-record.json"]), &record) == nil && record.Validate() == nil && record.Key() == key &&
		record.RecordDigest == expected.RecordDigest && record.LKGRecordDigest == desired.RecordDigest
}

func degradedRouteTargetTerminal(status ReleaseStatus, expected DesiredRelease) bool {
	return status.State == StateDegraded && status.TargetRecordDigest == expected.RecordDigest &&
		status.CurrentRecordDigest == expected.RecordDigest && status.LastSuccessfulLKG == expected.RecordDigest &&
		status.Health.Local.State == HealthHealthy && status.Health.Dependency.State == HealthHealthy &&
		status.Health.Route.State == HealthDegraded
}

func (store *KubeStore) SetDesiredToLKG(ctx context.Context, snapshot Snapshot) error {
	if store == nil || snapshot.Record.Validate() != nil || snapshot.DesiredResourceVersion == "" || snapshot.Desired.Generation >= math.MaxInt64 ||
		snapshot.Desired.RecordDigest != snapshot.Record.RecordDigest || !digestPattern.MatchString(snapshot.Record.LKGRecordDigest) ||
		!digestPattern.MatchString(snapshot.LKGMonitorRecordDigest) {
		return errors.New("DesiredRelease LKG rollback request is invalid")
	}
	target, exists := store.targets[snapshot.Key]
	if !exists {
		return errors.New("release Guardian target is not configured")
	}
	configMaps := store.client.CoreV1().ConfigMaps(target.Namespace)
	monitorName := monitorRecordNameFromDigest(target.MonitorComponent, snapshot.LKGMonitorRecordDigest)
	monitorMap, err := configMaps.Get(ctx, monitorName, metav1.GetOptions{})
	if err != nil || monitorMap.Immutable == nil || !*monitorMap.Immutable {
		return errors.New("Guardian LKG monitor record is absent or mutable")
	}
	_, _, _, monitor, _, _, err := decodeStableRecord(monitorMap.Data)
	if err != nil || monitor.RecordDigest != snapshot.LKGMonitorRecordDigest {
		return errors.New("Guardian LKG monitor record binding is invalid")
	}
	current, err := configMaps.Get(ctx, desiredName(snapshot.Key), metav1.GetOptions{})
	if err != nil || current.ResourceVersion != snapshot.DesiredResourceVersion {
		return errors.New("DesiredRelease changed before LKG resourceVersion CAS")
	}
	var observed DesiredRelease
	if decodeStrict([]byte(current.Data["desired.json"]), &observed) != nil || observed != snapshot.Desired {
		return errors.New("DesiredRelease payload changed before LKG CAS")
	}
	if snapshot.NativePublication != hasNativePublicationMarker(current.Annotations) ||
		(snapshot.NativePublication && (!validNativePublicationMarker(current.Annotations) ||
			current.Annotations[nativeIntentAnnotation] != snapshot.NativeIntent || current.Annotations[nativeFenceAnnotation] != strconv.FormatInt(snapshot.NativeFence, 10))) {
		return errors.New("DesiredRelease authority changed before LKG CAS")
	}
	next := DesiredRelease{
		APIVersion: APIVersion, Kind: DesiredReleaseKind, Component: snapshot.Key.Component, Group: snapshot.Key.Group,
		RecordDigest: snapshot.Record.LKGRecordDigest, Generation: snapshot.Desired.Generation + 1,
	}
	raw, err := declarativerelease.CanonicalJSON(next)
	if err != nil {
		return err
	}
	updated := current.DeepCopy()
	updated.Data = map[string]string{"desired.json": string(raw)}
	updated.Labels = guardianLabels(snapshot.Key)
	_, err = configMaps.Update(ctx, updated, metav1.UpdateOptions{})
	return err
}

// AdoptCurrentStable advances DesiredRelease to the canonical record derived
// from a newly verified monitor pointer. It is used only after a committed
// transition has been reconciled read-only under the component mutation Lease.
func (store *KubeStore) AdoptCurrentStable(ctx context.Context, key Key, expected DesiredRelease, expectedResourceVersion string, stable ReleaseRecord, monitorRecordDigest string) (DesiredRelease, error) {
	if store == nil || expected.Validate() != nil || expected.Key() != key || expectedResourceVersion == "" ||
		stable.Validate() != nil || stable.Key() != key || stable.LKGRecordDigest != monitorRecordDigest ||
		!digestPattern.MatchString(monitorRecordDigest) {
		return DesiredRelease{}, errors.New("current stable adoption request is invalid")
	}
	target, exists := store.targets[key]
	if !exists {
		return DesiredRelease{}, errors.New("release Guardian target is not configured")
	}
	stored, err := store.loadRelease(ctx, target)
	if err != nil {
		return DesiredRelease{}, err
	}
	canonical, monitor, err := canonicalStableReleaseRecord(key, stored.currentMonitorData)
	if err != nil || canonical != stable || monitor.RecordDigest != monitorRecordDigest || !SameCommittedReleaseTarget(stored.currentRecord, stable) {
		return DesiredRelease{}, errors.New("verified monitor does not derive the requested current stable record")
	}
	if stored.desired != expected || stored.desiredRV != expectedResourceVersion {
		return DesiredRelease{}, errors.New("DesiredRelease changed before current stable adoption CAS")
	}
	if expected.RecordDigest == stable.RecordDigest {
		return expected, nil
	}
	next := DesiredRelease{APIVersion: APIVersion, Kind: DesiredReleaseKind, Component: key.Component, Group: key.Group,
		RecordDigest: stable.RecordDigest, Generation: expected.Generation + 1}
	raw, err := declarativerelease.CanonicalJSON(next)
	if err != nil {
		return DesiredRelease{}, err
	}
	configMaps := store.client.CoreV1().ConfigMaps(target.Namespace)
	current, err := configMaps.Get(ctx, desiredName(key), metav1.GetOptions{})
	if err != nil || current.ResourceVersion != expectedResourceVersion {
		return DesiredRelease{}, errors.New("DesiredRelease changed before current stable resourceVersion CAS")
	}
	var observed DesiredRelease
	if decodeStrict([]byte(current.Data["desired.json"]), &observed) != nil || observed != expected {
		return DesiredRelease{}, errors.New("DesiredRelease payload changed before current stable CAS")
	}
	updated := current.DeepCopy()
	updated.Data = map[string]string{"desired.json": string(raw)}
	updated.Labels = guardianLabels(key)
	if _, err := configMaps.Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
		return DesiredRelease{}, err
	}
	return next, nil
}

func monitorRecordNameFromDigest(component, recordDigest string) string {
	suffix := strings.TrimPrefix(recordDigest, "sha256:")
	if len(suffix) > 16 {
		suffix = suffix[:16]
	}
	return "fugue-release-record-" + component + "-" + suffix
}

func stringMapEqual(left, right map[string]string) bool {
	if len(left) != len(right) {
		return false
	}
	for key, value := range left {
		if right[key] != value {
			return false
		}
	}
	return true
}

// A persisted verified monitor may select the published candidate record until
// Desired is canonicalized. Its LKG digest and envelope hash differ from the
// monitor-derived record, but every serving and health-contract identity must
// still match. This check cannot adopt a different target.
func SameCommittedReleaseTarget(current, canonical ReleaseRecord) bool {
	return current.Validate() == nil && canonical.Validate() == nil && current.Key() == canonical.Key() &&
		current.ConfigSHA == canonical.ConfigSHA && current.ImageDigest == canonical.ImageDigest &&
		current.ManifestDigest == canonical.ManifestDigest && current.HealthContractDigest == canonical.HealthContractDigest
}
