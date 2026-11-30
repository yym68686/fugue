package releaseguardian

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"fugue/internal/declarativerelease"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
)

const recoveryHistoryReadLimit = 16

type RecoveryRecordRef struct {
	Name            string `json:"name"`
	UID             string `json:"uid"`
	ResourceVersion string `json:"resourceVersion"`
}

type SealedRecoveryVersion struct {
	Record  RecoveryRecordRef                  `json:"record"`
	Monitor declarativerelease.MonitorRecord   `json:"monitor"`
	Receipt declarativerelease.ArtifactReceipt `json:"receipt"`
}

type SealedRecoveryPair struct {
	Namespace string                `json:"namespace"`
	Component string                `json:"component"`
	Pointer   RecoveryRecordRef     `json:"pointer"`
	Forward   SealedRecoveryVersion `json:"forward"`
	Rollback  SealedRecoveryVersion `json:"rollback"`
}

// ObserveSealedRecoveryPair reads verified monitor records, not desired
// candidates. The current record seals its rollback manifest and execution
// identity, but not the predecessor's receipt. Require a unique independent
// immutable monitor record that proves that exact predecessor, including
// reproduction of the original renderer's rollback bytes for direct releases.
// This does not prove serving placement, retention, or authority to recover.
func ObserveSealedRecoveryPair(ctx context.Context, client coreclient.CoreV1Interface, namespace, component string) (SealedRecoveryPair, error) {
	return observeSealedRecoveryPair(ctx, client, namespace, component, nil)
}

func observeSealedRecoveryPair(ctx context.Context, client coreclient.CoreV1Interface, namespace, component string, archive *sealedRecoveryArchive) (SealedRecoveryPair, error) {
	if client == nil || !componentPattern.MatchString(namespace) || !componentPattern.MatchString(component) {
		return SealedRecoveryPair{}, errors.New("sealed recovery observation requires a Kubernetes namespace and release component")
	}
	maps := client.ConfigMaps(namespace)
	pointerName := "fugue-release-monitor-" + component
	pointer, err := maps.Get(ctx, pointerName, metav1.GetOptions{})
	if err != nil {
		return SealedRecoveryPair{}, fmt.Errorf("read recovery monitor pointer: %w", err)
	}
	state, currentName, err := readRecoveryMonitorPointer(pointer, namespace, component)
	if err != nil {
		return SealedRecoveryPair{}, err
	}
	object, err := maps.Get(ctx, currentName, metav1.GetOptions{})
	if err != nil {
		return SealedRecoveryPair{}, fmt.Errorf("read current recovery record: %w", err)
	}
	current, err := readSealedRecoveryRecord(object, namespace, component)
	if err != nil || current.version.Monitor.RecordDigest != state.RecordDigest || current.prepared.ConfigSHA != state.ConfigSHA {
		return SealedRecoveryPair{}, errors.New("recovery monitor pointer does not bind the current verified record")
	}
	if !current.prepared.LKG.Present || current.workload.Namespace != namespace {
		return SealedRecoveryPair{}, errors.New("current recovery record has no verified rollback workload in its namespace")
	}

	filter := labels.SelectorFromSet(labels.Set{
		"app.kubernetes.io/managed-by": "fugue-declarative-release",
		"fugue.pro/component":          component,
		"fugue.pro/config-sha":         current.prepared.LKG.ConfigSHA,
	})
	history, err := maps.List(ctx, metav1.ListOptions{LabelSelector: filter.String(), Limit: recoveryHistoryReadLimit})
	if err != nil {
		return SealedRecoveryPair{}, fmt.Errorf("read exact rollback release history: %w", err)
	}
	if history.Continue != "" || len(history.Items) > recoveryHistoryReadLimit {
		return SealedRecoveryPair{}, errors.New("rollback release history exceeds the recovery observation bound")
	}
	var rollback sealedRecoveryRecord
	var binding string
	for i := range history.Items {
		item := &history.Items[i]
		if !strings.HasPrefix(item.Name, "fugue-release-record-"+component+"-") || item.Name == currentName {
			continue
		}
		candidate, err := readSealedRecoveryRecord(item, namespace, component)
		if err != nil || candidate.prepared.ConfigSHA != current.prepared.LKG.ConfigSHA {
			return SealedRecoveryPair{}, errors.New("invalid sealed record in rollback release history")
		}
		candidateBinding := sealedRollbackBinding(current, candidate)
		if candidateBinding == "" {
			continue
		}
		if rollback.version.Record.Name != "" {
			return SealedRecoveryPair{}, errors.New("multiple sealed records match the exact rollback release")
		}
		rollback = candidate
		binding = candidateBinding
	}
	if rollback.version.Record.Name == "" {
		return SealedRecoveryPair{}, errors.New("no sealed record matches the exact rollback release")
	}

	if err := recheckRecoveryRecords(ctx, maps, namespace, component, current.version.Record, rollback.version.Record, recoveryRef(pointer)); err != nil {
		return SealedRecoveryPair{}, err
	}
	pair := SealedRecoveryPair{Namespace: namespace, Component: component, Pointer: recoveryRef(pointer),
		Forward: current.version, Rollback: rollback.version}
	if archive != nil {
		*archive = sealedRecoveryArchive{Schema: recoveryArchiveSchema,
			Namespace: namespace, Component: component, Pointer: pair.Pointer, State: state,
			Forward:  archivedRecoveryRecord{Ref: pair.Forward.Record, Files: current.files},
			Rollback: archivedRecoveryRecord{Ref: pair.Rollback.Record, Files: rollback.files}}
		if binding == recoveryRollbackLegacyRender {
			archive.Schema = recoveryArchiveLegacyRenderSchema
		}
	}
	return pair, nil
}

func readRecoveryMonitorPointer(pointer *corev1.ConfigMap, namespace, component string) (declarativerelease.MonitorState, string, error) {
	var state declarativerelease.MonitorState
	if !recoveryObjectIs(pointer, namespace, "fugue-release-monitor-"+component, component) ||
		decodeStrict([]byte(pointer.Data["state.json"]), &state) != nil || state.Validate() != nil ||
		state.Component != component || pointer.Labels["fugue.pro/config-sha"] != state.ConfigSHA ||
		state.RollbackStatus != "" {
		return declarativerelease.MonitorState{}, "", errors.New("recovery monitor pointer has invalid or rolled-back state")
	}
	currentName := monitorRecordNameFromDigest(component, state.RecordDigest)
	if pointer.Data["recordName"] != currentName {
		return declarativerelease.MonitorState{}, "", errors.New("recovery monitor pointer differs from its sealed record")
	}
	return state, currentName, nil
}

// revalidateSealedRecoveryPair is for a pair already read and verified from an
// independently pinned archive. Only initial discovery may list history.
// Revalidation follows the exact archived identities, never a live pointer
// to another record, and still rejects a concurrent change during collection.
func revalidateSealedRecoveryPair(ctx context.Context, client coreclient.CoreV1Interface, pair SealedRecoveryPair) error {
	if client == nil {
		return errors.New("sealed recovery revalidation requires a Kubernetes observation client")
	}
	maps := client.ConfigMaps(pair.Namespace)
	pointer, err := maps.Get(ctx, pair.Pointer.Name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("read archived recovery monitor pointer: %w", err)
	}
	state, currentName, err := readRecoveryMonitorPointer(pointer, pair.Namespace, pair.Component)
	if err != nil {
		return err
	}
	if string(pointer.UID) != pair.Pointer.UID || currentName != pair.Forward.Record.Name ||
		state.RecordDigest != pair.Forward.Monitor.RecordDigest || state.ConfigSHA != pair.Forward.Monitor.ConfigSHA {
		return errors.New("live recovery monitor no longer selects the archived forward record")
	}
	for _, want := range []SealedRecoveryVersion{pair.Forward, pair.Rollback} {
		object, err := maps.Get(ctx, want.Record.Name, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("read archived recovery record %s: %w", want.Record.Name, err)
		}
		record, err := readSealedRecoveryRecord(object, pair.Namespace, pair.Component)
		if err != nil || record.version != want {
			return errors.Join(errors.New("live recovery record differs from the archived identity"), err)
		}
	}
	return recheckRecoveryRecords(ctx, maps, pair.Namespace, pair.Component, pair.Forward.Record, pair.Rollback.Record, recoveryRef(pointer))
}

func recheckRecoveryRecords(ctx context.Context, maps coreclient.ConfigMapInterface, namespace, component string, refs ...RecoveryRecordRef) error {
	// A pointer or immutable-object replacement during collection invalidates
	// the observation, including deletion/recreation under the same name.
	for _, ref := range refs {
		latest, err := maps.Get(ctx, ref.Name, metav1.GetOptions{})
		if err != nil || !recoveryObjectIs(latest, namespace, ref.Name, component) || recoveryRef(latest) != ref {
			return errors.Join(errors.New("verified recovery records changed during observation"), err)
		}
	}
	return nil
}

type sealedRecoveryRecord struct {
	version  SealedRecoveryVersion
	prepared declarativerelease.ExecutionPlan
	workload declarativerelease.Workload
	release  declarativerelease.PlanRelease
	forward  []byte
	lkg      []byte
	files    map[string]string
}

func readSealedRecoveryRecord(object *corev1.ConfigMap, namespace, component string) (sealedRecoveryRecord, error) {
	if object == nil || !recoveryObjectIs(object, namespace, object.Name, component) ||
		object.Immutable == nil || !*object.Immutable || len(object.BinaryData) != 0 || totalConfigMapBytes(object.Data) > maxRecordBytes {
		return sealedRecoveryRecord{}, errors.New("invalid immutable recovery record metadata")
	}
	record, err := decodeSealedRecoveryRecord(recoveryRef(object), object.Data, component)
	if err != nil || object.Labels["fugue.pro/config-sha"] != record.version.Monitor.ConfigSHA {
		return sealedRecoveryRecord{}, errors.New("invalid binding in immutable recovery record")
	}
	return record, nil
}

func decodeSealedRecoveryRecord(ref RecoveryRecordRef, data map[string]string, component string) (sealedRecoveryRecord, error) {
	if ref.UID == "" || ref.ResourceVersion == "" || totalConfigMapBytes(data) > maxRecordBytes {
		return sealedRecoveryRecord{}, errors.New("invalid immutable recovery record identity or size")
	}
	plan, artifact, prepared, monitor, forward, lkg, err := decodeStableRecord(data)
	release, ok := releaseForComponent(plan, component)
	if err != nil || !ok || monitor.Component != component || prepared.Component != component ||
		ref.Name != monitorRecordNameFromDigest(component, monitor.RecordDigest) ||
		!prepared.Forward.Present || artifact.Component != component || artifact.ConfigSHA != prepared.Forward.ConfigSHA ||
		artifact.ImmutableRef != prepared.Forward.ImageRef || artifact.OCIRevision != prepared.Forward.OCIRevision ||
		artifact.PlanDigest != plan.PlanDigest || artifact.IntentDigest != release.IntentDigest || prepared.IntentDigest != release.IntentDigest {
		return sealedRecoveryRecord{}, errors.New("invalid binding in immutable recovery record")
	}
	return sealedRecoveryRecord{
		version:  SealedRecoveryVersion{Record: ref, Monitor: monitor, Receipt: artifact},
		prepared: prepared, workload: release.Workload, release: release, forward: forward, lkg: lkg, files: data,
	}, nil
}

func sealedRollbackBinding(current, rollback sealedRecoveryRecord) string {
	if current.version.Record.Name == rollback.version.Record.Name || !current.prepared.LKG.Present ||
		recoveryWorkloadKey(rollback.workload) != recoveryWorkloadKey(current.workload) {
		return ""
	}
	lkg, predecessor := current.prepared.LKG, rollback.prepared.Forward
	if lkg == predecessor && bytes.Equal(rollback.forward, current.lkg) {
		return recoveryRollbackExact
	}
	if current.version.Receipt.Verification == declarativerelease.VerificationIndependentOCI ||
		rollback.version.Receipt.Verification == declarativerelease.VerificationIndependentOCI ||
		rollback.release.Delivery != nil || !slices.Equal(current.release.ArtifactTargets, rollback.release.ArtifactTargets) {
		return ""
	}
	predecessor.ManifestDigest = lkg.ManifestDigest
	if predecessor != lkg {
		return ""
	}
	rendered, err := declarativerelease.RenderLegacyRollbackFromVerifiedForward(current.release, current.prepared, rollback.forward)
	if err != nil || !bytes.Equal(rendered, current.lkg) {
		return ""
	}
	return recoveryRollbackLegacyRender
}

func recoveryObjectIs(object *corev1.ConfigMap, namespace, name, component string) bool {
	return object != nil && object.Namespace == namespace && object.Name == name && object.UID != "" && object.ResourceVersion != "" && object.DeletionTimestamp == nil &&
		object.Labels["app.kubernetes.io/managed-by"] == "fugue-declarative-release" && object.Labels["fugue.pro/component"] == component
}

func recoveryRef(object metav1.Object) RecoveryRecordRef {
	return RecoveryRecordRef{Name: object.GetName(), UID: string(object.GetUID()), ResourceVersion: object.GetResourceVersion()}
}

type recoveryWorkload struct {
	resource  declarativerelease.ResourceIdentity
	container string
}

func recoveryWorkloadKey(w declarativerelease.Workload) recoveryWorkload {
	return recoveryWorkload{resource: declarativerelease.ResourceIdentity{
		APIVersion: w.APIVersion, Kind: w.Kind, Namespace: w.Namespace, Name: w.Name,
	}, container: w.Container}
}
