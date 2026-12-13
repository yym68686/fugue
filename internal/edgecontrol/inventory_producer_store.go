package edgecontrol

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"sort"
	"strings"
	"time"
)

const (
	maxGroupInventoryProducerObservations = 256
	maxGroupInventoryProducerNonces       = 32
)

type GroupInventoryProducerState struct {
	Generation   uint64                              `json:"generation"`
	ActiveEpoch  GroupActiveEpoch                    `json:"active_epoch"`
	RecentNonces []string                            `json:"recent_nonces"`
	Observations []GroupInventoryProducerObservation `json:"observations"`
}

type GroupInventoryProducerObservation struct {
	CredentialID       string        `json:"credential_id"`
	TokenID            string        `json:"token_id"`
	NodeID             string        `json:"node_id"`
	Slot               string        `json:"slot"`
	ProducerGeneration uint64        `json:"producer_generation"`
	ObservedAt         time.Time     `json:"observed_at"`
	Instance           GroupInstance `json:"instance"`
	// Captured from this authenticated producer's envelope. A newer heartbeat
	// from another node cannot move an old observation into a new serving fence.
	// Older persisted observations stay readable, but require a fresh heartbeat
	// before contributing to compilation; their missing epoch is never inferred.
	ServingEpoch *GroupActiveEpoch `json:"serving_epoch,omitempty"`
}

func (store *PersistentGroupStore) StoreGroupInventoryProducerHeartbeat(
	ctx context.Context,
	identity GroupInventoryProducerIdentity,
	heartbeat GroupInventoryHeartbeat,
	now time.Time,
) (GroupInventorySnapshot, error) {
	var stored GroupInventorySnapshot
	var committedProducer GroupInventoryProducerState
	now = now.UTC()
	if err := validateAuthorityInventoryProducerHeartbeat(heartbeat, identity, now); err != nil {
		return GroupInventorySnapshot{}, err
	}
	groupID := normalizeGroupID(identity.GroupID)
	err := store.withGroupState(ctx, groupID, true, func(state *persistentGroupState) error {
		currentSequence := uint64(0)
		if state.Inventory != nil {
			currentSequence = state.Inventory.Sequence
		}
		if heartbeat.ExpectedSequence != currentSequence {
			return ErrGroupInventoryCASConflict
		}
		producer := state.InventoryProducer
		if producer == nil {
			producer = &GroupInventoryProducerState{}
		}
		if heartbeat.ProducerGeneration != producer.Generation+1 {
			return ErrGroupInventoryProducerGeneration
		}
		for _, nonce := range producer.RecentNonces {
			if nonce == heartbeat.Nonce {
				return ErrGroupInventoryProducerReplay
			}
		}
		epoch := heartbeat.Inventory.ActiveEpoch
		deferEpoch := store.deferInventoryEpochWrite && !producerHasServingEpoch(producer)
		// This reader-first stage cannot aggregate old, unbound observations.
		// Keep a single original envelope, and reject membership expansion until
		// the next release enables the durable per-producer writer.
		if deferEpoch && (epoch.MinHealthyInstances != 1 || len(producer.Observations) > 1 ||
			len(producer.Observations) == 1 && (producer.Observations[0].NodeID != identity.NodeID || producer.Observations[0].Slot != epoch.Slot)) {
			return ErrGroupInventoryProducerEpoch
		}
		switch {
		case epoch.FenceSequence < producer.ActiveEpoch.FenceSequence:
			// Independent Front generations are ordered on their own node.
			// Record the authenticated observation without changing the group
			// fence. The compiler still requires exact original epoch equality.
			if store.nodeWorkerGroup != groupID || deferEpoch || heartbeat.Inventory.Instances[0].BootstrapEligibility != nil ||
				!producer.acceptsMemberObservation(identity.NodeID, epoch) {
				return ErrGroupInventoryProducerEpoch
			}
		case epoch.FenceSequence == producer.ActiveEpoch.FenceSequence && !equalGroupServingEpoch(epoch, producer.ActiveEpoch):
			return ErrGroupInventoryProducerEpoch
		default:
			producer.ActiveEpoch = epoch
		}
		producer.Generation = heartbeat.ProducerGeneration
		producer.RecentNonces = append(producer.RecentNonces, heartbeat.Nonce)
		if len(producer.RecentNonces) > maxGroupInventoryProducerNonces {
			producer.RecentNonces = append([]string(nil), producer.RecentNonces[len(producer.RecentNonces)-maxGroupInventoryProducerNonces:]...)
		}

		instance := heartbeat.Inventory.Instances[0]
		observation := GroupInventoryProducerObservation{
			CredentialID: identity.CredentialID, TokenID: identity.TokenID, NodeID: identity.NodeID, Slot: instance.Slot,
			ProducerGeneration: heartbeat.ProducerGeneration, ObservedAt: now, Instance: instance, ServingEpoch: &epoch,
		}
		if deferEpoch {
			observation.ServingEpoch = nil
		}
		replaced := false
		for index := range producer.Observations {
			if producer.Observations[index].NodeID == observation.NodeID && producer.Observations[index].Slot == observation.Slot {
				producer.Observations[index] = observation
				replaced = true
				break
			}
		}
		if !replaced {
			if len(producer.Observations) >= maxGroupInventoryProducerObservations {
				return errGroupInventoryInvalid
			}
			producer.Observations = append(producer.Observations, observation)
		}
		sort.Slice(producer.Observations, func(i, j int) bool {
			left := producer.Observations[i].NodeID + "\x00" + producer.Observations[i].Slot
			right := producer.Observations[j].NodeID + "\x00" + producer.Observations[j].Slot
			return left < right
		})

		instances := make([]GroupInstance, 0, len(producer.Observations))
		for _, current := range producer.Observations {
			if current.ObservedAt.After(now.Add(maxInventoryHeartbeatClockSkew)) || now.Sub(current.ObservedAt) > maxInventoryHeartbeatTTL {
				continue
			}
			instances = append(instances, current.Instance)
		}
		sort.Slice(instances, func(i, j int) bool {
			left := instances[i].EdgeID + "\x00" + instances[i].Slot + "\x00" + instances[i].InstanceUID
			right := instances[j].EdgeID + "\x00" + instances[j].Slot + "\x00" + instances[j].InstanceUID
			return left < right
		})
		stored = GroupInventorySnapshot{
			Schema: GroupInventorySchemaV1, GroupID: groupID, FaultDomainID: producer.ActiveEpoch.FaultDomainID, EdgePoolID: producer.ActiveEpoch.EdgePoolID, Sequence: currentSequence + 1,
			ActiveEpoch: producer.ActiveEpoch, Instances: instances, ObservedAt: now,
		}
		stored.Generation = groupInventoryProducerGeneration(producer.Generation, stored)
		state.InventoryProducer = producer
		state.Inventory = &stored
		committedProducer = cloneGroupInventoryProducerState(*producer)
		return nil
	})
	if err == nil {
		stored.verifiedProducer = &committedProducer
		stored.allowLegacySingleProducer = store.deferInventoryEpochWrite
	}
	return cloneGroupInventorySnapshot(stored), err
}

// This is only an observation of a known single-writer member. It cannot
// enroll a node, restore a previous slot, or change an existing local fence.
func (producer *GroupInventoryProducerState) acceptsMemberObservation(node string, epoch GroupActiveEpoch) bool {
	if epoch.MinHealthyInstances != 1 || producer.ActiveEpoch.MinHealthyInstances != 1 {
		return false
	}
	var latest *GroupActiveEpoch
	for _, observation := range producer.Observations {
		if observation.NodeID != node {
			continue
		}
		previous := observation.ServingEpoch
		if previous == nil {
			return false
		}
		if latest == nil || previous.FenceSequence > latest.FenceSequence {
			latest = previous
		}
	}
	if latest == nil || latest.FaultDomainID != epoch.FaultDomainID || latest.EdgePoolID != epoch.EdgePoolID {
		return false
	}
	return epoch == *latest || epoch.FenceSequence > latest.FenceSequence
}

func inventoryWithProducer(snapshot GroupInventorySnapshot, producer *GroupInventoryProducerState, allowLegacySingleProducer bool) GroupInventorySnapshot {
	snapshot = cloneGroupInventorySnapshot(snapshot)
	snapshot.allowLegacySingleProducer = allowLegacySingleProducer
	if producer != nil {
		copy := cloneGroupInventoryProducerState(*producer)
		snapshot.verifiedProducer = &copy
	}
	return snapshot
}

func (store *PersistentGroupStore) ReadGroupInventoryProducerState(ctx context.Context, groupID string) (GroupInventoryProducerState, bool, error) {
	var out GroupInventoryProducerState
	exists := false
	err := store.withGroupState(ctx, groupID, false, func(state *persistentGroupState) error {
		if state.InventoryProducer == nil {
			return nil
		}
		out = cloneGroupInventoryProducerState(*state.InventoryProducer)
		exists = true
		return nil
	})
	return out, exists, err
}

func validateGroupInventoryProducerState(value GroupInventoryProducerState, groupID string) error {
	if value.Generation == 0 || value.ActiveEpoch.GroupID != groupID || value.ActiveEpoch.Slot != normalizeSlot(value.ActiveEpoch.Slot) ||
		!validEdgeSlot(value.ActiveEpoch.Slot) || strings.TrimSpace(value.ActiveEpoch.ReleaseEpoch) == "" ||
		value.ActiveEpoch.FenceSequence == 0 || value.ActiveEpoch.MinHealthyInstances <= 0 ||
		len(value.RecentNonces) == 0 || len(value.RecentNonces) > maxGroupInventoryProducerNonces ||
		len(value.Observations) == 0 || len(value.Observations) > maxGroupInventoryProducerObservations {
		return errors.New("edge-control persistent inventory producer state is invalid")
	}
	seenNonces := make(map[string]struct{}, len(value.RecentNonces))
	for _, nonce := range value.RecentNonces {
		if !inventoryNoncePattern.MatchString(nonce) {
			return errors.New("edge-control persistent inventory producer nonce is invalid")
		}
		if _, duplicate := seenNonces[nonce]; duplicate {
			return errors.New("edge-control persistent inventory producer nonce is duplicated")
		}
		seenNonces[nonce] = struct{}{}
	}
	previous := ""
	for _, observation := range value.Observations {
		identity := observation.NodeID + "\x00" + observation.Slot
		if identity <= previous || strings.TrimSpace(observation.CredentialID) == "" || strings.TrimSpace(observation.TokenID) == "" ||
			strings.TrimSpace(observation.NodeID) == "" || observation.NodeID != observation.Instance.EdgeID ||
			observation.Slot != normalizeSlot(observation.Slot) || !validEdgeSlot(observation.Slot) || observation.Slot != observation.Instance.Slot ||
			observation.ProducerGeneration == 0 || observation.ProducerGeneration > value.Generation || observation.ObservedAt.IsZero() ||
			observation.Instance.GroupID != groupID || strings.TrimSpace(observation.Instance.InstanceUID) == "" || strings.TrimSpace(observation.Instance.ReleaseEpoch) == "" {
			return errors.New("edge-control persistent inventory producer observation is invalid")
		}
		if epoch := observation.ServingEpoch; epoch != nil {
			if epoch.GroupID != groupID || epoch.Slot != observation.Slot || epoch.ReleaseEpoch != observation.Instance.ReleaseEpoch ||
				epoch.FaultDomainID != observation.Instance.FaultDomainID || epoch.EdgePoolID != observation.Instance.EdgePoolID ||
				epoch.FenceSequence == 0 || epoch.FenceSequence > value.ActiveEpoch.FenceSequence || epoch.MinHealthyInstances <= 0 ||
				epoch.FenceSequence == value.ActiveEpoch.FenceSequence && !equalGroupServingEpoch(*epoch, value.ActiveEpoch) {
				return errors.New("edge-control persistent inventory observation epoch is invalid")
			}
		}
		previous = identity
	}
	return nil
}

func cloneGroupInventoryProducerState(value GroupInventoryProducerState) GroupInventoryProducerState {
	value.RecentNonces = append([]string(nil), value.RecentNonces...)
	value.Observations = append([]GroupInventoryProducerObservation(nil), value.Observations...)
	for i := range value.Observations {
		value.Observations[i].Instance = cloneInventoryInstance(value.Observations[i].Instance)
		if epoch := value.Observations[i].ServingEpoch; epoch != nil {
			copy := *epoch
			value.Observations[i].ServingEpoch = &copy
		}
	}
	return value
}

func equalGroupServingEpoch(left, right GroupActiveEpoch) bool {
	return left.GroupID == right.GroupID && left.Slot == right.Slot &&
		left.FenceSequence == right.FenceSequence && left.MinHealthyInstances == right.MinHealthyInstances
}

func groupInventoryProducerGeneration(producerGeneration uint64, snapshot GroupInventorySnapshot) string {
	material := struct {
		ProducerGeneration uint64           `json:"producer_generation"`
		GroupID            string           `json:"edge_group_id"`
		ActiveEpoch        GroupActiveEpoch `json:"active_epoch"`
		Instances          []GroupInstance  `json:"instances"`
	}{producerGeneration, snapshot.GroupID, snapshot.ActiveEpoch, snapshot.Instances}
	raw, err := json.Marshal(material)
	if err != nil {
		panic(err)
	}
	digest := sha256.Sum256(raw)
	return "inventory-" + hex.EncodeToString(digest[:])
}

func bootstrapProducerBound(snapshot GroupInventorySnapshot, instance GroupInstance) bool {
	eligibility := instance.BootstrapEligibility
	if eligibility == nil {
		return false
	}
	if snapshot.verifiedProducer == nil {
		return inventoryProducerGeneration(eligibility.ProducerGeneration) == strings.TrimSpace(snapshot.Generation)
	}
	observation, ok := inventoryInstanceProducerBound(snapshot, instance)
	return ok && observation.ProducerGeneration == eligibility.ProducerGeneration
}

// An aggregate's top-level topology describes its latest envelope. Each
// physical producer retains its own authenticated fault domain and pool; a
// shared authority is not evidence that its machines share a failure domain.
func inventoryInstanceProducerBound(snapshot GroupInventorySnapshot, instance GroupInstance) (GroupInventoryProducerObservation, bool) {
	producer := snapshot.verifiedProducer
	if producer == nil || validateGroupInventoryProducerState(*producer, snapshot.GroupID) != nil || snapshot.Generation != groupInventoryProducerGeneration(producer.Generation, snapshot) {
		return GroupInventoryProducerObservation{}, false
	}
	for _, observation := range producer.Observations {
		if observation.NodeID == instance.EdgeID && observation.Slot == instance.Slot && reflect.DeepEqual(observation.Instance, instance) {
			epochBound := observation.ServingEpoch != nil && equalGroupServingEpoch(*observation.ServingEpoch, snapshot.ActiveEpoch)
			if observation.ServingEpoch == nil && snapshot.allowLegacySingleProducer {
				epochBound = legacySingleProducerBound(snapshot, observation)
			}
			return observation, epochBound &&
				!observation.ObservedAt.After(snapshot.ObservedAt) && snapshot.ObservedAt.Sub(observation.ObservedAt) < maxInventoryHeartbeatTTL
		}
	}
	return GroupInventoryProducerObservation{}, false
}

// Once any original epoch is durable, even the compatibility reader preserves
// the extended format on rollback. It can never strip that evidence.
func producerHasServingEpoch(producer *GroupInventoryProducerState) bool {
	for _, observation := range producer.Observations {
		if observation.ServingEpoch != nil {
			return true
		}
	}
	return false
}

// The sole latest observation and aggregate were committed from the SAME
// authenticated envelope. This does not infer epochs for older observations,
// does not authorize more than one member, and is unavailable in normal mode.
func legacySingleProducerBound(snapshot GroupInventorySnapshot, observation GroupInventoryProducerObservation) bool {
	producer := snapshot.verifiedProducer
	epoch := snapshot.ActiveEpoch
	return producer != nil && len(producer.Observations) == 1 && len(snapshot.Instances) == 1 &&
		epoch.MinHealthyInstances == 1 && producer.ActiveEpoch == epoch &&
		observation.ProducerGeneration == producer.Generation && observation.ObservedAt.Equal(snapshot.ObservedAt) &&
		observation.Instance.GroupID == epoch.GroupID && observation.Slot == epoch.Slot &&
		observation.Instance.ReleaseEpoch == epoch.ReleaseEpoch && observation.Instance.FaultDomainID == epoch.FaultDomainID &&
		observation.Instance.EdgePoolID == epoch.EdgePoolID
}
