// Package edgeactivation validates edge membership, cutover and health observations.
package edgeactivation

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/contract"
)

var ErrNotReady = errors.New("edge instance fencing is not ready")

const (
	HealthyObservationsRequired   = 2
	unhealthyObservationsRequired = 2
	LegacySlot                    = "legacy"
	LegacyEpoch                   = "legacy-flat-v0"
)

func Next(current model.EdgeActivationState, advance model.EdgeActivationAdvance, instances []model.EdgeNodeInstance, currentEpochs []model.EdgeActiveEpoch, now time.Time) (model.EdgeActivationState, error) {
	if current.Remediation != nil && current.Remediation.Phase != model.EdgeRemediationPhaseVerified {
		return model.EdgeActivationState{}, contract.ErrConflict
	}
	if !allowedEdgeActivationTransition(current.Phase, advance.ToPhase) {
		return model.EdgeActivationState{}, contract.ErrConflict
	}
	for _, receipt := range current.Receipts {
		if receipt.PhaseNonce == advance.PhaseNonce {
			return model.EdgeActivationState{}, contract.ErrConflict
		}
	}
	if advance.ToPhase == model.EdgeActivationActionRollback {
		if current.Rollback == nil || advance.EvidenceDigest == "" || advance.PlanDigest != current.PlanDigest || advance.ReleaseID != current.ReleaseID || advance.ReleaseRecordUID != current.ReleaseRecordUID || advance.ReleaseRecordVersion != current.ReleaseRecordVersion || advance.ReleaseRecordDigest != current.ReleaseRecordDigest {
			return model.EdgeActivationState{}, contract.ErrConflict
		}
		snapshot := current.Rollback
		next := current
		next.Phase = snapshot.Phase
		next.RouteAuthority = snapshot.RouteAuthority
		next.PlanDigest = snapshot.PlanDigest
		next.ReleaseID = snapshot.ReleaseID
		next.ReleaseRecordUID = snapshot.ReleaseRecordUID
		next.ReleaseRecordVersion = snapshot.ReleaseRecordVersion
		next.ReleaseRecordDigest = snapshot.ReleaseRecordDigest
		next.ExpectedInstances = append([]model.EdgeExpectedInstance(nil), snapshot.ExpectedInstances...)
		next.CandidateEpochs = nil
		next.PreviousActiveEpochs = nil
		next.PreviousAuthority = ""
		next.LegacySnapshotDigest = snapshot.LegacySnapshotDigest
		next.APIReplicaGeneration = snapshot.APIReplicaGeneration
		next.SoakStartedAt = snapshot.SoakStartedAt
		next.Rollback = nil
		next.Generation++
		next.UpdatedAt = now
		next.Receipts = append(next.Receipts, model.EdgeActivationReceipt{Sequence: next.Generation, FromPhase: current.Phase, ToPhase: next.Phase, PlanDigest: advance.PlanDigest, EvidenceDigest: advance.EvidenceDigest, ReleaseID: advance.ReleaseID, Actor: advance.Actor, ReleaseFence: advance.ReleaseFence, PhaseNonce: advance.PhaseNonce, Authorization: advance.AuthorizationDigest, KeyID: advance.AuthorizationKeyID, KeyGeneration: advance.AuthorizationKeyGeneration, RunnerObservedSecretUID: advance.AuthorizationRunnerObservedSecretUID, RunnerObservedSecretVersion: advance.AuthorizationRunnerObservedSecretVersion, RecordedAt: now})
		return next, nil
	}
	if advance.ToPhase != model.EdgeActivationPhaseLegacyAuthoritative {
		if advance.PlanDigest == "" || advance.EvidenceDigest == "" || advance.ReleaseID == "" || advance.ReleaseRecordUID == "" || advance.ReleaseRecordVersion == "" || advance.ReleaseRecordDigest == "" || advance.LegacySnapshotDigest == "" {
			return model.EdgeActivationState{}, contract.ErrInvalidInput
		}
	}
	if current.Phase != model.EdgeActivationPhaseLegacyAuthoritative && advance.ToPhase != model.EdgeActivationPhaseLegacyAuthoritative && advance.ToPhase != model.EdgeActivationPhaseShadow {
		if advance.PlanDigest != current.PlanDigest || advance.ReleaseID != current.ReleaseID || advance.ReleaseRecordUID != current.ReleaseRecordUID || advance.ReleaseRecordVersion != current.ReleaseRecordVersion || advance.ReleaseRecordDigest != current.ReleaseRecordDigest || advance.LegacySnapshotDigest != current.LegacySnapshotDigest {
			return model.EdgeActivationState{}, contract.ErrConflict
		}
	}
	if advance.ToPhase == model.EdgeActivationPhaseFenced {
		if err := verifyEdgeFenceCandidates(advance.ExpectedInstances, advance.ActiveEpochs, instances); err != nil {
			return model.EdgeActivationState{}, err
		}
	}
	if advance.ToPhase == model.EdgeActivationPhaseActive {
		if strings.TrimSpace(advance.APIReplicaGeneration) == "" || !sameExpectedEdgeInstances(current.ExpectedInstances, advance.ExpectedInstances) || len(current.CandidateEpochs) == 0 {
			return model.EdgeActivationState{}, contract.ErrConflict
		}
	}
	if advance.ToPhase == model.EdgeActivationPhaseEnforced && current.SoakStartedAt == nil {
		return model.EdgeActivationState{}, contract.ErrConflict
	}

	next := current
	next.Phase = advance.ToPhase
	next.Generation++
	if advance.ToPhase == model.EdgeActivationPhaseLegacyAuthoritative {
		next.RouteAuthority = model.EdgeRouteAuthorityLegacy
		next.PlanDigest = ""
		next.ReleaseID = ""
		next.ReleaseRecordUID = ""
		next.ReleaseRecordVersion = ""
		next.ReleaseRecordDigest = ""
		next.ExpectedInstances = nil
		next.CandidateEpochs = nil
		next.APIReplicaGeneration = ""
		next.SoakStartedAt = nil
	} else {
		if advance.ToPhase == model.EdgeActivationPhaseShadow {
			next.Rollback = &model.EdgeActivationSnapshot{Phase: current.Phase, RouteAuthority: current.RouteAuthority, PlanDigest: current.PlanDigest, ReleaseID: current.ReleaseID, ReleaseRecordUID: current.ReleaseRecordUID, ReleaseRecordVersion: current.ReleaseRecordVersion, ReleaseRecordDigest: current.ReleaseRecordDigest, ExpectedInstances: append([]model.EdgeExpectedInstance(nil), current.ExpectedInstances...), ActiveEpochs: append([]model.EdgeActiveEpoch(nil), currentEpochs...), LegacySnapshotDigest: current.LegacySnapshotDigest, APIReplicaGeneration: current.APIReplicaGeneration, SoakStartedAt: current.SoakStartedAt}
		}
		next.PlanDigest = advance.PlanDigest
		next.ReleaseID = advance.ReleaseID
		next.ReleaseRecordUID = advance.ReleaseRecordUID
		next.ReleaseRecordVersion = advance.ReleaseRecordVersion
		next.ReleaseRecordDigest = advance.ReleaseRecordDigest
		next.LegacySnapshotDigest = advance.LegacySnapshotDigest
		if len(advance.ExpectedInstances) > 0 {
			next.ExpectedInstances = append([]model.EdgeExpectedInstance(nil), advance.ExpectedInstances...)
		}
		if advance.ToPhase == model.EdgeActivationPhaseFenced {
			next.CandidateEpochs = append([]model.EdgeActiveEpoch(nil), advance.ActiveEpochs...)
		}
		if advance.APIReplicaGeneration != "" {
			next.APIReplicaGeneration = advance.APIReplicaGeneration
		}
		if advance.ToPhase == model.EdgeActivationPhaseActive {
			next.PreviousAuthority = current.RouteAuthority
			next.RouteAuthority = model.EdgeRouteAuthorityActiveEpoch
			next.CandidateEpochs = nil
			copy := now
			next.SoakStartedAt = &copy
		}
	}
	next.UpdatedAt = now
	next.Receipts = append(next.Receipts, model.EdgeActivationReceipt{
		Sequence:                    next.Generation,
		FromPhase:                   current.Phase,
		ToPhase:                     next.Phase,
		PlanDigest:                  advance.PlanDigest,
		EvidenceDigest:              advance.EvidenceDigest,
		ReleaseID:                   advance.ReleaseID,
		Actor:                       advance.Actor,
		ReleaseFence:                advance.ReleaseFence,
		PhaseNonce:                  advance.PhaseNonce,
		Authorization:               advance.AuthorizationDigest,
		KeyID:                       advance.AuthorizationKeyID,
		KeyGeneration:               advance.AuthorizationKeyGeneration,
		RunnerObservedSecretUID:     advance.AuthorizationRunnerObservedSecretUID,
		RunnerObservedSecretVersion: advance.AuthorizationRunnerObservedSecretVersion,
		RecordedAt:                  now,
	})
	return next, nil
}

func allowedEdgeActivationTransition(from, to string) bool {
	if to == model.EdgeActivationActionRollback {
		return from == model.EdgeActivationPhaseShadow || from == model.EdgeActivationPhaseFenced || from == model.EdgeActivationPhaseActive
	}
	if to == model.EdgeActivationPhaseLegacyAuthoritative {
		return from == model.EdgeActivationPhaseShadow || from == model.EdgeActivationPhaseFenced || from == model.EdgeActivationPhaseActive || from == model.EdgeActivationPhaseEnforced
	}
	switch from {
	case model.EdgeActivationPhaseLegacyAuthoritative:
		return to == model.EdgeActivationPhaseShadow
	case model.EdgeActivationPhaseShadow:
		return to == model.EdgeActivationPhaseFenced
	case model.EdgeActivationPhaseFenced:
		return to == model.EdgeActivationPhaseActive
	case model.EdgeActivationPhaseActive:
		return to == model.EdgeActivationPhaseEnforced
	case model.EdgeActivationPhaseEnforced:
		return to == model.EdgeActivationPhaseShadow
	default:
		return false
	}
}

func verifyEdgeFenceCandidates(expected []model.EdgeExpectedInstance, epochs []model.EdgeActiveEpoch, instances []model.EdgeNodeInstance) error {
	if len(expected) == 0 || len(epochs) == 0 {
		return contract.ErrInvalidInput
	}
	epochByGroup := make(map[string]model.EdgeActiveEpoch, len(epochs))
	for _, raw := range epochs {
		epoch, err := NormalizeEpoch(raw)
		if err != nil {
			return err
		}
		if _, ok := epochByGroup[epoch.EdgeGroupID]; ok {
			return contract.ErrConflict
		}
		epochByGroup[epoch.EdgeGroupID] = epoch
	}
	instanceByKey := make(map[string]model.EdgeNodeInstance, len(instances))
	for _, instance := range instances {
		instanceByKey[InstanceKey(instance)] = instance
	}
	groups := map[string]int{}
	for _, item := range expected {
		needle := model.EdgeNodeInstance{EdgeID: item.EdgeID, EdgeGroupID: item.EdgeGroupID, Slot: item.Slot, InstanceUID: item.InstanceUID, ReleaseEpoch: item.ReleaseEpoch}
		key := InstanceKey(needle)
		instance, ok := instanceByKey[key]
		if !ok {
			return fmt.Errorf("%w: expected edge instance is missing", ErrNotReady)
		}
		epoch, ok := epochByGroup[item.EdgeGroupID]
		if !ok || !MatchesEpoch(instance, epoch) || !instance.EffectiveHealthy || instance.ConsecutiveHealthy < HealthyObservationsRequired || HardFailure(instance) || instance.Node.Draining || model.NormalizeEdgeTLSStatus(instance.Node.TLSStatus) != model.EdgeTLSStatusReady {
			return fmt.Errorf("%w: expected edge instance is not eligible", ErrNotReady)
		}
		groups[item.EdgeGroupID]++
	}
	for groupID, epoch := range epochByGroup {
		if groups[groupID] < epoch.MinHealthyInstances {
			return fmt.Errorf("%w: active epoch has insufficient expected instances", ErrNotReady)
		}
	}
	return nil
}

func NormalizeAdvance(advance model.EdgeActivationAdvance) (model.EdgeActivationAdvance, error) {
	advance.ToPhase = strings.TrimSpace(strings.ToLower(advance.ToPhase))
	advance.PlanDigest = NormalizeEvidenceDigest(advance.PlanDigest)
	advance.EvidenceDigest = NormalizeEvidenceDigest(advance.EvidenceDigest)
	advance.ReleaseRecordDigest = NormalizeEvidenceDigest(advance.ReleaseRecordDigest)
	advance.LegacySnapshotDigest = NormalizeEvidenceDigest(advance.LegacySnapshotDigest)
	advance.ReleaseID = NormalizeToken(advance.ReleaseID, 256)
	advance.ReleaseRecordUID = NormalizeToken(advance.ReleaseRecordUID, 128)
	advance.ReleaseRecordVersion = NormalizeToken(advance.ReleaseRecordVersion, 128)
	advance.APIReplicaGeneration = NormalizeToken(advance.APIReplicaGeneration, 256)
	advance.Actor = strings.TrimSpace(advance.Actor)
	advance.ReleaseFence = NormalizeToken(advance.ReleaseFence, 512)
	advance.PhaseNonce = NormalizeEvidenceDigest(advance.PhaseNonce)
	advance.AuthorizationDigest = NormalizeEvidenceDigest(advance.AuthorizationDigest)
	advance.AuthorizationKeyID = NormalizeToken(advance.AuthorizationKeyID, 128)
	advance.AuthorizationKeyGeneration = NormalizeToken(advance.AuthorizationKeyGeneration, 128)
	advance.AuthorizationRunnerObservedSecretUID = NormalizeToken(advance.AuthorizationRunnerObservedSecretUID, 128)
	advance.AuthorizationRunnerObservedSecretVersion = NormalizeToken(advance.AuthorizationRunnerObservedSecretVersion, 128)
	if advance.ExpectedGeneration == 0 || advance.Actor == "" || advance.ReleaseFence == "" || advance.PhaseNonce == "" || advance.AuthorizationDigest == "" || advance.AuthorizationKeyID == "" || advance.AuthorizationKeyGeneration == "" || advance.AuthorizationRunnerObservedSecretUID == "" || advance.AuthorizationRunnerObservedSecretVersion == "" || (!validEdgeActivationPhase(advance.ToPhase) && advance.ToPhase != model.EdgeActivationActionRollback) {
		return model.EdgeActivationAdvance{}, contract.ErrInvalidInput
	}
	for index := range advance.ExpectedInstances {
		item := &advance.ExpectedInstances[index]
		item.EdgeID = NormalizeID(item.EdgeID)
		item.EdgeGroupID = NormalizeGroupID(item.EdgeGroupID)
		item.Slot = NormalizeSlot(item.Slot, false)
		item.InstanceUID = NormalizeToken(item.InstanceUID, 128)
		item.ReleaseEpoch = NormalizeToken(item.ReleaseEpoch, 256)
		if item.EdgeID == "" || item.EdgeGroupID == "" || item.Slot == "" || item.InstanceUID == "" || item.ReleaseEpoch == "" {
			return model.EdgeActivationAdvance{}, contract.ErrInvalidInput
		}
	}
	sortExpectedEdgeInstances(advance.ExpectedInstances)
	for index := 1; index < len(advance.ExpectedInstances); index++ {
		if edgeExpectedInstanceKey(advance.ExpectedInstances[index-1]) == edgeExpectedInstanceKey(advance.ExpectedInstances[index]) {
			return model.EdgeActivationAdvance{}, contract.ErrConflict
		}
	}
	return advance, nil
}

func NormalizeState(state model.EdgeActivationState) (model.EdgeActivationState, error) {
	if state.Schema != model.EdgeActivationSchemaV1 || !validEdgeActivationPhase(state.Phase) || (state.RouteAuthority != model.EdgeRouteAuthorityLegacy && state.RouteAuthority != model.EdgeRouteAuthorityActiveEpoch) || state.Generation == 0 || state.CreatedAt.IsZero() || state.UpdatedAt.IsZero() {
		return model.EdgeActivationState{}, ErrNotReady
	}
	if (state.Phase == model.EdgeActivationPhaseActive || state.Phase == model.EdgeActivationPhaseEnforced) != (state.RouteAuthority == model.EdgeRouteAuthorityActiveEpoch) {
		return model.EdgeActivationState{}, ErrNotReady
	}
	seenNonces := map[string]struct{}{}
	lastSequence := uint64(0)
	for _, receipt := range state.Receipts {
		if receipt.Sequence <= lastSequence || receipt.Sequence > state.Generation || NormalizeEvidenceDigest(receipt.PlanDigest) == "" || NormalizeEvidenceDigest(receipt.EvidenceDigest) == "" || NormalizeEvidenceDigest(receipt.PhaseNonce) == "" || NormalizeEvidenceDigest(receipt.Authorization) == "" || NormalizeToken(receipt.ReleaseFence, 512) == "" || NormalizeToken(receipt.KeyID, 128) == "" || NormalizeToken(receipt.KeyGeneration, 128) == "" || NormalizeToken(receipt.RunnerObservedSecretUID, 128) == "" || NormalizeToken(receipt.RunnerObservedSecretVersion, 128) == "" {
			return model.EdgeActivationState{}, ErrNotReady
		}
		if _, exists := seenNonces[receipt.PhaseNonce]; exists {
			return model.EdgeActivationState{}, ErrNotReady
		}
		seenNonces[receipt.PhaseNonce] = struct{}{}
		lastSequence = receipt.Sequence
	}
	if state.Remediation != nil {
		action := state.Remediation
		if action.Schema != model.EdgeRemediationSchemaV1 || action.Sequence == 0 || (action.Phase != model.EdgeRemediationPhasePrepared && action.Phase != model.EdgeRemediationPhaseCommitted && action.Phase != model.EdgeRemediationPhaseVerified && action.Phase != model.EdgeRemediationPhaseRollbackPending) || NormalizeEvidenceDigest(action.Nonce) == "" || NormalizeEvidenceDigest(action.AuthorizationDigest) == "" || action.PlanDigest != state.PlanDigest || action.ReleaseID != state.ReleaseID || action.CreatedAt.IsZero() || action.UpdatedAt.IsZero() {
			return model.EdgeActivationState{}, ErrNotReady
		}
	}
	sortExpectedEdgeInstances(state.ExpectedInstances)
	return state, nil
}

func validEdgeActivationPhase(phase string) bool {
	switch phase {
	case model.EdgeActivationPhaseLegacyAuthoritative, model.EdgeActivationPhaseShadow, model.EdgeActivationPhaseFenced, model.EdgeActivationPhaseActive, model.EdgeActivationPhaseEnforced:
		return true
	default:
		return false
	}
}

func UsesInstanceRoutes(state model.EdgeActivationState) bool {
	return state.RouteAuthority == model.EdgeRouteAuthorityActiveEpoch
}

func NormalizeEvidenceDigest(value string) string {
	value = strings.TrimSpace(strings.ToLower(value))
	if len(value) != len("sha256:")+sha256.Size*2 || !strings.HasPrefix(value, "sha256:") {
		return ""
	}
	if _, err := hex.DecodeString(strings.TrimPrefix(value, "sha256:")); err != nil {
		return ""
	}
	return value
}

func edgeExpectedInstanceKey(item model.EdgeExpectedInstance) string {
	return strings.Join([]string{item.EdgeID, item.EdgeGroupID, item.Slot, item.InstanceUID, item.ReleaseEpoch}, "\x00")
}

func sortExpectedEdgeInstances(items []model.EdgeExpectedInstance) {
	sort.Slice(items, func(i, j int) bool { return edgeExpectedInstanceKey(items[i]) < edgeExpectedInstanceKey(items[j]) })
}

func sameExpectedEdgeInstances(left, right []model.EdgeExpectedInstance) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if edgeExpectedInstanceKey(left[index]) != edgeExpectedInstanceKey(right[index]) {
			return false
		}
	}
	return true
}

func VerifyReadiness(instances []model.EdgeNodeInstance, epochs []model.EdgeActiveEpoch, controls []model.EdgeNode, activation model.EdgeActivationState) error {
	normalized, err := NormalizeState(activation)
	if err != nil {
		return err
	}
	if err := verifyMaterial(instances, epochs, controls, normalized); err != nil {
		return err
	}
	if normalized.Phase == model.EdgeActivationPhaseFenced {
		return verifyEdgeFenceCandidates(normalized.ExpectedInstances, normalized.CandidateEpochs, instances)
	}
	return nil
}

func verifyMaterial(instances []model.EdgeNodeInstance, activeEpochs []model.EdgeActiveEpoch, controls []model.EdgeNode, activation model.EdgeActivationState) error {
	epochs := make(map[string]model.EdgeActiveEpoch, len(activeEpochs))
	for _, epoch := range activeEpochs {
		normalized, err := NormalizeEpoch(epoch)
		if err != nil {
			return fmt.Errorf("%w: invalid active epoch", ErrNotReady)
		}
		if _, exists := epochs[normalized.EdgeGroupID]; exists {
			return fmt.Errorf("%w: duplicate active epoch for %s", ErrNotReady, normalized.EdgeGroupID)
		}
		epochs[normalized.EdgeGroupID] = normalized
	}
	instanceKeys := make(map[string]struct{}, len(instances))
	controlGroups := make(map[string]string, len(controls))
	for _, node := range controls {
		edgeID := NormalizeID(node.ID)
		groupID := NormalizeGroupID(node.EdgeGroupID)
		if edgeID == "" || groupID == "" {
			return fmt.Errorf("%w: invalid edge control identity", ErrNotReady)
		}
		if existing, ok := controlGroups[edgeID]; ok && existing != groupID {
			return fmt.Errorf("%w: ambiguous edge control identity", ErrNotReady)
		}
		controlGroups[edgeID] = groupID
	}
	activeMatches := make(map[string]int, len(epochs))
	instanceGroups := make(map[string]struct{})
	for _, instance := range instances {
		normalized, err := NormalizeStoredInstance(instance)
		if err != nil {
			return fmt.Errorf("%w: invalid edge instance", ErrNotReady)
		}
		key := InstanceKey(normalized)
		if _, exists := instanceKeys[key]; exists {
			return fmt.Errorf("%w: duplicate edge instance", ErrNotReady)
		}
		if controlGroups[normalized.EdgeID] != normalized.EdgeGroupID {
			return fmt.Errorf("%w: edge instance control identity mismatch", ErrNotReady)
		}
		if normalized.Slot != LegacySlot {
			instanceGroups[normalized.EdgeGroupID] = struct{}{}
		}
		instanceKeys[key] = struct{}{}
		if epoch, ok := epochs[normalized.EdgeGroupID]; ok && MatchesEpoch(normalized, epoch) {
			activeMatches[normalized.EdgeGroupID]++
		}
	}
	if UsesInstanceRoutes(activation) {
		for edgeGroupID := range epochs {
			if activeMatches[edgeGroupID] == 0 {
				return fmt.Errorf("%w: active epoch %s has no exact instance", ErrNotReady, edgeGroupID)
			}
		}
		for edgeGroupID := range instanceGroups {
			if _, ok := epochs[edgeGroupID]; !ok {
				return fmt.Errorf("%w: edge instance group %s has no active epoch", ErrNotReady, edgeGroupID)
			}
		}
	}
	return nil
}

func NormalizeEpoch(epoch model.EdgeActiveEpoch) (model.EdgeActiveEpoch, error) {
	epoch.EdgeGroupID = NormalizeGroupID(epoch.EdgeGroupID)
	epoch.Slot = NormalizeSlot(epoch.Slot, false)
	epoch.ReleaseEpoch = NormalizeToken(epoch.ReleaseEpoch, 256)
	if epoch.EdgeGroupID == "" || epoch.Slot == "" || epoch.ReleaseEpoch == "" || epoch.FenceSequence == 0 {
		return model.EdgeActiveEpoch{}, contract.ErrInvalidInput
	}
	if epoch.MinHealthyInstances == 0 {
		epoch.MinHealthyInstances = 1
	}
	if epoch.MinHealthyInstances < 1 || epoch.MinHealthyInstances > 64 {
		return model.EdgeActiveEpoch{}, contract.ErrInvalidInput
	}
	epoch.ActivatedAt = epoch.ActivatedAt.UTC()
	epoch.CreatedAt = epoch.CreatedAt.UTC()
	epoch.UpdatedAt = epoch.UpdatedAt.UTC()
	return epoch, nil
}

func NormalizeInstance(instance model.EdgeNodeInstance) (model.EdgeNodeInstance, error) {
	instance.EdgeID = NormalizeID(instance.EdgeID)
	instance.EdgeGroupID = NormalizeGroupID(instance.EdgeGroupID)
	instance.Slot = NormalizeSlot(instance.Slot, false)
	instance.InstanceUID = NormalizeToken(instance.InstanceUID, 128)
	instance.ReleaseEpoch = NormalizeToken(instance.ReleaseEpoch, 256)
	instance.FailureClass = strings.TrimSpace(strings.ToLower(instance.FailureClass))
	if instance.EdgeID == "" || instance.EdgeGroupID == "" || instance.Slot == "" || instance.InstanceUID == "" || instance.ReleaseEpoch == "" {
		return model.EdgeNodeInstance{}, contract.ErrInvalidInput
	}
	switch instance.FailureClass {
	case model.EdgeInstanceFailureNone, model.EdgeInstanceFailureSignatureInvalid, model.EdgeInstanceFailureMaxStaleExceeded, model.EdgeInstanceFailureIdentityDrift:
	default:
		return model.EdgeNodeInstance{}, contract.ErrInvalidInput
	}
	instance.Node.ID = firstNonEmpty(instance.Node.ID, instance.EdgeID)
	instance.Node.EdgeGroupID = firstNonEmpty(instance.Node.EdgeGroupID, instance.EdgeGroupID)
	instance.Node.TokenHash = ""
	if NormalizeID(instance.Node.ID) != instance.EdgeID || NormalizeGroupID(instance.Node.EdgeGroupID) != instance.EdgeGroupID {
		return model.EdgeNodeInstance{}, contract.ErrInvalidInput
	}
	node, err := NormalizeNode(instance.Node)
	if err != nil {
		return model.EdgeNodeInstance{}, err
	}
	instance.Node = node
	return instance, nil
}

func NormalizeStoredInstance(instance model.EdgeNodeInstance) (model.EdgeNodeInstance, error) {
	if instance.Slot == LegacySlot {
		instance.EdgeID = NormalizeID(instance.EdgeID)
		instance.EdgeGroupID = NormalizeGroupID(instance.EdgeGroupID)
		instance.InstanceUID = NormalizeToken(instance.InstanceUID, 128)
		instance.ReleaseEpoch = NormalizeToken(instance.ReleaseEpoch, 256)
		if instance.EdgeID == "" || instance.EdgeGroupID == "" || instance.InstanceUID == "" || instance.ReleaseEpoch != LegacyEpoch {
			return model.EdgeNodeInstance{}, contract.ErrInvalidInput
		}
		return instance, nil
	}
	return NormalizeInstance(instance)
}

func NormalizeSlot(value string, allowLegacy bool) string {
	value = strings.TrimSpace(strings.ToLower(value))
	switch value {
	case model.EdgeSlotA, model.EdgeSlotB, model.EdgeSlotDirect:
		return value
	case LegacySlot:
		if allowLegacy {
			return value
		}
	}
	return ""
}

func NormalizeToken(value string, maxLength int) string {
	value = strings.TrimSpace(strings.ToLower(value))
	if value == "" || len(value) > maxLength {
		return ""
	}
	for _, character := range value {
		switch {
		case character >= 'a' && character <= 'z':
		case character >= '0' && character <= '9':
		case strings.ContainsRune("-._:+/@", character):
		default:
			return ""
		}
	}
	return value
}

func MatchesEpoch(instance model.EdgeNodeInstance, epoch model.EdgeActiveEpoch) bool {
	return instance.EdgeGroupID == epoch.EdgeGroupID && instance.Slot == epoch.Slot && instance.ReleaseEpoch == epoch.ReleaseEpoch
}

func InstanceKey(instance model.EdgeNodeInstance) string {
	return strings.Join([]string{instance.EdgeID, instance.EdgeGroupID, instance.Slot, instance.InstanceUID, instance.ReleaseEpoch}, "\x00")
}

func HardFailure(instance model.EdgeNodeInstance) bool {
	switch instance.FailureClass {
	case model.EdgeInstanceFailureSignatureInvalid, model.EdgeInstanceFailureMaxStaleExceeded, model.EdgeInstanceFailureIdentityDrift:
		return true
	default:
		return false
	}
}

func ReportsHealthy(instance model.EdgeNodeInstance) bool {
	if !instance.Node.Healthy || instance.Node.Draining {
		return false
	}
	switch model.NormalizeEdgeHealthStatus(instance.Node.Status) {
	case model.EdgeHealthHealthy:
		return true
	case model.EdgeHealthDegraded:
		return strings.TrimSpace(instance.Node.CaddyLastError) == "" && instance.Node.CaddyRouteCount > 0
	default:
		return false
	}
}

func ObserveHealth(next *model.EdgeNodeInstance, previous model.EdgeNodeInstance, now time.Time) {
	stableHealthy := ReportsHealthy(*next) && !HardFailure(*next)
	if stableHealthy {
		next.ConsecutiveHealthy = previous.ConsecutiveHealthy + 1
		next.ConsecutiveUnhealthy = 0
		next.EffectiveHealthy = previous.EffectiveHealthy || next.ConsecutiveHealthy >= HealthyObservationsRequired
	} else {
		next.ConsecutiveHealthy = 0
		next.ConsecutiveUnhealthy = previous.ConsecutiveUnhealthy + 1
		next.EffectiveHealthy = previous.EffectiveHealthy && next.ConsecutiveUnhealthy < unhealthyObservationsRequired && !HardFailure(*next)
	}
	if previous.EffectiveHealthy != next.EffectiveHealthy || previous.HealthStateSince.IsZero() {
		next.HealthStateSince = now
	} else {
		next.HealthStateSince = previous.HealthStateSince
	}
}

func NormalizeNode(node model.EdgeNode) (model.EdgeNode, error) {
	node.ID = NormalizeID(node.ID)
	node.EdgeGroupID = NormalizeGroupID(node.EdgeGroupID)
	node.WorkloadMode = model.NormalizeEdgeWorkloadMode(node.WorkloadMode)
	if node.WorkloadMode == "" {
		node.WorkloadMode = model.EdgeWorkloadModeStatic
	}
	node.CanaryState = model.NormalizeEdgeCanaryState(node.CanaryState)
	node.PublicProbeStatus = model.NormalizeEdgePublicProbeStatus(node.PublicProbeStatus)
	node.Region = normalizeEdgeMetadataValue(node.Region)
	node.Country = normalizeEdgeMetadataValue(node.Country)
	node.PublicHostname = NormalizeHostname(node.PublicHostname)
	node.PublicIPv4 = strings.TrimSpace(node.PublicIPv4)
	node.PublicIPv6 = strings.TrimSpace(node.PublicIPv6)
	node.MeshIP = strings.TrimSpace(node.MeshIP)
	node.Status = model.NormalizeEdgeHealthStatus(strings.TrimSpace(node.Status))
	node.RouteBundleVersion = strings.TrimSpace(node.RouteBundleVersion)
	node.DNSBundleVersion = strings.TrimSpace(node.DNSBundleVersion)
	node.CaddyAppliedVersion = strings.TrimSpace(node.CaddyAppliedVersion)
	node.CaddyLastError = strings.TrimSpace(node.CaddyLastError)
	node.CacheStatus = strings.TrimSpace(node.CacheStatus)
	node.TLSStatus = model.NormalizeEdgeTLSStatus(strings.TrimSpace(node.TLSStatus))
	node.TLSLastMessage = strings.TrimSpace(node.TLSLastMessage)
	node.PublicProbeLastError = strings.TrimSpace(node.PublicProbeLastError)
	node.LastError = strings.TrimSpace(node.LastError)
	node.TokenPrefix = strings.TrimSpace(node.TokenPrefix)
	node.TokenHash = strings.TrimSpace(node.TokenHash)
	if node.CaddyRouteCount < 0 {
		node.CaddyRouteCount = 0
	}
	if node.CanaryWeight < 0 {
		node.CanaryWeight = 0
	}
	if node.ID == "" || node.EdgeGroupID == "" || node.Status == "" {
		return model.EdgeNode{}, contract.ErrInvalidInput
	}
	return node, nil
}

func NormalizeID(edgeID string) string {
	return strings.TrimSpace(strings.ToLower(edgeID))
}

func NormalizeHostname(hostname string) string {
	return strings.Trim(strings.TrimSpace(strings.ToLower(hostname)), ".")
}

func normalizeEdgeMetadataValue(value string) string {
	return strings.TrimSpace(strings.ToLower(value))
}

func NormalizeGroupID(edgeGroupID string) string {
	return strings.TrimSpace(strings.ToLower(edgeGroupID))
}

func firstNonEmpty(value, fallback string) string {
	if strings.TrimSpace(value) != "" {
		return strings.TrimSpace(value)
	}
	return fallback
}
