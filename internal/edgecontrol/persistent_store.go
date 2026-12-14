package edgecontrol

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"fugue/internal/model"
)

const (
	persistentGroupStateSchemaV1 = "edge-control-persistent-group-state/v1"
	// Group authority keeps append-only shadow and publication evidence. A
	// busy group can reach the old 64 MiB ceiling before an LKG recovery gets
	// a chance to append its bounded audit record, stranding serving traffic.
	// Keep enough headroom for recovery while retaining the existing bounded
	// compaction behavior.
	maxPersistentGroupStateBytes          = 96 << 20
	maxDecodedPersistentGroupStateBytes   = 256 << 20
	targetPersistentGroupStateBytes       = 48 << 20
	retainedGroupCandidateBundles         = 8
	persistentGroupStateDigestPlaceholder = "sha256:" + "0000000000000000000000000000000000000000000000000000000000000000"
)

var (
	ErrGroupInventoryCASConflict = errors.New("edge-control group inventory CAS conflict")
	ErrGroupInventorySequence    = errors.New("edge-control group inventory sequence must advance exactly once")
	ErrGroupInventoryNotFound    = errors.New("edge-control group inventory not found")
	ErrGroupShadowInputCAS       = errors.New("edge-control group shadow input CAS conflict")
)

type persistentGroupState struct {
	Schema                           string                       `json:"schema"`
	GroupID                          string                       `json:"edge_group_id"`
	Revision                         uint64                       `json:"revision"`
	Inventory                        *GroupInventorySnapshot      `json:"inventory,omitempty"`
	InventoryProducer                *GroupInventoryProducerState `json:"inventory_producer,omitempty"`
	Ledger                           []GroupShadowLedgerEntry     `json:"ledger,omitempty"`
	AuthorityLedger                  []GroupAuthorityLedgerEntry  `json:"authority_ledger,omitempty"`
	Published                        *GroupPublishedBundle        `json:"published_bundle,omitempty"`
	Candidate                        *GroupCandidateBundle        `json:"candidate_bundle,omitempty"`
	CandidateHistory                 []GroupCandidateBundle       `json:"candidate_history,omitempty"`
	CompileInputsRequired            bool                         `json:"compile_inputs_required,omitempty"`
	CompileInputAttestationsRequired bool                         `json:"compile_input_attestations_required,omitempty"`
	RetentionInputs                  []GroupCompileInput          `json:"retention_inputs,omitempty"`
	PendingRootsRequired             bool                         `json:"pending_roots_required,omitempty"`
	PendingRootRecords               []GroupPendingRootRecord     `json:"pending_root_records,omitempty"`
	PublicationOriginalsFromSequence uint64                       `json:"publication_originals_from_sequence,omitempty"`
	PublicationOriginals             []GroupPublishedBundle       `json:"publication_originals,omitempty"`
	Digest                           string                       `json:"digest"`
}

// PersistentGroupStore owns one checksummed, atomically replaced state file
// and one CAS sequence per edge group. A corrupt group file cannot prevent any
// other group from being read or advanced.
type PersistentGroupStore struct {
	root                     string
	deferInventoryEpochWrite bool
	nodeWorkerGroup          string
	compressStateWrites      bool
	retainCompileInputs      bool
	compileInputKeyringDir   string
	summaryMu                sync.RWMutex
	summaries                map[string]persistentGroupSummary
	stateMu                  sync.Mutex
	validated                map[string]validatedGroupState
	compressedGroups         map[string]bool
	storageReports           map[string]time.Time
}

type validatedGroupState struct {
	fingerprint [sha256.Size]byte
	state       persistentGroupState
}

type persistentGroupSummary struct {
	status AuthorityGroupStoreSnapshot
	stage  GroupCandidateStageSnapshot
}

// PersistentGroupStoreOptions controls a staged durable-format upgrade. It
// changes no serving policy or positive publication. Deferral is only usable
// for a single producer until the preceding code can read per-producer epochs.
type PersistentGroupStoreOptions struct {
	// Set only by the immutable Guardian mode for this group.
	NodeWorkerGroup          string
	DeferInventoryEpochWrite bool
	CompressStateWrites      bool
	// Reader-first format capability; never enabled implicitly. Once a group
	// records this requirement, reopening with false cannot bypass it.
	RetainCompileInputs bool
	// Trusted projected group policy, required for every new source capture.
	// Reopening without it permits historical reads, never unsigned appends.
	CompileInputKeyringDir string
	// OFF unless an independently authenticated, budgeted registry transport
	// is explicitly supplied. Durable policy cannot be disabled on reopen.
}

func OpenPersistentGroupStore(root string) (*PersistentGroupStore, error) {
	return OpenPersistentGroupStoreWithOptions(root, PersistentGroupStoreOptions{})
}

func OpenPersistentGroupStoreWithOptions(root string, options PersistentGroupStoreOptions) (*PersistentGroupStore, error) {
	keyringDir := strings.TrimSpace(options.CompileInputKeyringDir)
	if keyringDir != options.CompileInputKeyringDir || keyringDir != "" && (!filepath.IsAbs(keyringDir) || filepath.Clean(keyringDir) != keyringDir) || options.RetainCompileInputs && keyringDir == "" {
		return nil, ErrGroupCompileInput
	}
	root = strings.TrimSpace(root)
	if root == "" || !filepath.IsAbs(root) || filepath.Clean(root) != root {
		return nil, errors.New("edge-control persistent state directory must be an absolute normalized path")
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, fmt.Errorf("create edge-control persistent state directory: %w", err)
	}
	info, err := os.Lstat(root)
	if err != nil {
		return nil, fmt.Errorf("inspect edge-control persistent state directory: %w", err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0o007 != 0 {
		return nil, errors.New("edge-control persistent state directory must be a non-world-accessible real directory")
	}
	// A process killed while atomically replacing a state file can leave its
	// private temporary JSON behind. These files are never a recovery source:
	// the durable group file remains the only checksummed state. Remove only
	// our exact temporary-file shape so repeated OOM/restart cycles cannot turn
	// the PVC into an unbounded source of disk and inode pressure.
	if entries, readErr := os.ReadDir(root); readErr == nil {
		for _, entry := range entries {
			name := entry.Name()
			if !strings.HasPrefix(name, ".group-state-") || !strings.HasSuffix(name, ".tmp") {
				continue
			}
			path := filepath.Join(root, name)
			st, statErr := os.Lstat(path)
			if statErr == nil && st.Mode().IsRegular() && st.Mode().Perm()&0o007 == 0 {
				_ = os.Remove(path)
			}
		}
	}
	return &PersistentGroupStore{root: root, nodeWorkerGroup: options.NodeWorkerGroup, deferInventoryEpochWrite: options.DeferInventoryEpochWrite, compressStateWrites: options.CompressStateWrites, retainCompileInputs: options.RetainCompileInputs, compileInputKeyringDir: keyringDir, summaries: make(map[string]persistentGroupSummary), validated: make(map[string]validatedGroupState), compressedGroups: map[string]bool{}, storageReports: map[string]time.Time{}}, nil
}

func (store *PersistentGroupStore) StoreGroupInventoryCAS(ctx context.Context, groupID string, expectedSequence uint64, snapshot GroupInventorySnapshot) error {
	groupID = normalizeGroupID(groupID)
	if groupID == "" || snapshot.Schema != GroupInventorySchemaV1 || normalizeGroupID(snapshot.GroupID) != groupID || snapshot.Sequence == 0 || strings.TrimSpace(snapshot.Generation) == "" {
		return errGroupInventoryInvalid
	}
	snapshot = cloneGroupInventorySnapshot(snapshot)
	return store.withGroupState(ctx, groupID, true, func(state *persistentGroupState) error {
		if state.InventoryProducer != nil {
			return ErrGroupInventoryProducerIdentity
		}
		currentSequence := uint64(0)
		if state.Inventory != nil {
			currentSequence = state.Inventory.Sequence
		}
		if currentSequence != expectedSequence {
			return ErrGroupInventoryCASConflict
		}
		if snapshot.Sequence != currentSequence+1 {
			return ErrGroupInventorySequence
		}
		state.Inventory = &snapshot
		return nil
	})
}

func (store *PersistentGroupStore) ReadGroupInventory(ctx context.Context, groupID string) (GroupInventorySnapshot, error) {
	var inventory GroupInventorySnapshot
	err := store.withGroupState(ctx, groupID, false, func(state *persistentGroupState) error {
		if state.Inventory == nil {
			return ErrGroupInventoryNotFound
		}
		inventory = inventoryWithProducer(*state.Inventory, state.InventoryProducer, store.deferInventoryEpochWrite)
		return nil
	})
	return inventory, err
}

func (store *PersistentGroupStore) Head(ctx context.Context, groupID string) (GroupShadowLedgerEntry, bool, error) {
	var head GroupShadowLedgerEntry
	exists := false
	err := store.withGroupState(ctx, groupID, false, func(state *persistentGroupState) error {
		if len(state.Ledger) == 0 {
			return nil
		}
		head = cloneGroupShadowLedgerEntry(state.Ledger[len(state.Ledger)-1])
		exists = true
		return nil
	})
	return head, exists, err
}

func (store *PersistentGroupStore) AppendCAS(ctx context.Context, groupID string, expectedSequence uint64, entry GroupShadowLedgerEntry) (GroupShadowLedgerEntry, error) {
	var appended GroupShadowLedgerEntry
	err := store.withGroupState(ctx, groupID, true, func(state *persistentGroupState) error {
		if state.Inventory == nil {
			if entry.InventoryGeneration != "" || entry.InventoryDigest != "" {
				return ErrGroupShadowInputCAS
			}
		} else {
			// Compare with the same locally authenticated provenance supplied to
			// the compiler, while still holding the durable inventory writer lock.
			inventory := *state.Inventory
			inventory.verifiedProducer = state.InventoryProducer
			inventory.allowLegacySingleProducer = store.deferInventoryEpochWrite
			if entry.InventoryGeneration != strings.TrimSpace(inventory.Generation) || entry.InventoryDigest != groupInventorySemanticDigest(inventory) {
				return ErrGroupShadowInputCAS
			}
		}
		var err error
		appended, err = prepareGroupShadowLedgerAppend(state.GroupID, expectedSequence, state.Ledger, entry)
		if err != nil {
			return err
		}
		if (store.retainCompileInputs || state.CompileInputsRequired) && appended.Status == GroupShadowStatusCompiled {
			if err := retainGroupCompileInput(ctx, state, appended, entry.compileInput, store.deferInventoryEpochWrite, store.compileInputKeyringDir); err != nil {
				return err
			}
		}
		appended.compileInput = nil
		state.Ledger = append(state.Ledger, appended)
		return nil
	})
	return cloneGroupShadowLedgerEntry(appended), err
}

func (store *PersistentGroupStore) History(ctx context.Context, groupID string) ([]GroupShadowLedgerEntry, error) {
	var history []GroupShadowLedgerEntry
	err := store.withGroupState(ctx, groupID, false, func(state *persistentGroupState) error {
		history = make([]GroupShadowLedgerEntry, len(state.Ledger))
		for index := range state.Ledger {
			history[index] = cloneGroupShadowLedgerEntry(state.Ledger[index])
		}
		return nil
	})
	return history, err
}

func (store *PersistentGroupStore) ReadGroupAuthority(ctx context.Context, groupID string) (GroupAuthorityState, error) {
	var snapshot GroupAuthorityState
	err := store.withGroupState(ctx, groupID, false, func(state *persistentGroupState) error {
		if len(state.AuthorityLedger) > 0 {
			snapshot.LedgerHead = state.AuthorityLedger[len(state.AuthorityLedger)-1]
			snapshot.LedgerExists = true
		}
		if state.Published != nil {
			snapshot.Published = cloneGroupPublishedBundle(*state.Published)
			snapshot.PublishedExists = true
		}
		return nil
	})
	return snapshot, err
}

// ReadGroupServingAuthority returns the last fully validated in-process
// projection. HTTP serving must not parse the full append-only audit history
// under the writer lock for every bundle request.
func (store *PersistentGroupStore) ReadGroupServingAuthority(ctx context.Context, groupID string) (GroupAuthorityState, error) {
	summary, err := store.readGroupSummary(ctx, groupID)
	if err != nil {
		return GroupAuthorityState{}, err
	}
	authority := summary.status.Authority
	if authority.PublishedExists {
		authority.Published = cloneGroupPublishedBundle(authority.Published)
	}
	return authority, nil
}

func (store *PersistentGroupStore) ReadGroupCandidate(ctx context.Context, groupID string) (GroupCandidateBundle, bool, error) {
	var candidate GroupCandidateBundle
	exists := false
	err := store.withGroupState(ctx, groupID, false, func(state *persistentGroupState) error {
		if state.Candidate != nil {
			candidate = cloneGroupCandidateBundle(*state.Candidate)
			exists = true
		}
		return nil
	})
	return candidate, exists, err
}

// ReadGroupServingCandidate is the candidate equivalent of
// ReadGroupServingAuthority. Mutations still validate the durable state before
// refreshing this projection.
func (store *PersistentGroupStore) ReadGroupServingCandidate(ctx context.Context, groupID string) (GroupCandidateBundle, bool, error) {
	summary, err := store.readGroupSummary(ctx, groupID)
	if err != nil {
		return GroupCandidateBundle{}, false, err
	}
	if !summary.status.CandidateExists {
		return GroupCandidateBundle{}, false, nil
	}
	return cloneGroupCandidateBundle(summary.status.Candidate), true, nil
}

func (store *PersistentGroupStore) ReadGroupCandidateStage(ctx context.Context, groupID string) (GroupCandidateStageSnapshot, error) {
	summary, err := store.readGroupSummary(ctx, groupID)
	return cloneGroupCandidateStageSnapshot(summary.stage), err
}

func (store *PersistentGroupStore) ReadGroupCandidateByEpoch(ctx context.Context, groupID string, epoch uint64) (GroupCandidateBundle, bool, error) {
	if epoch == 0 {
		return GroupCandidateBundle{}, false, errors.New("edge-control candidate epoch is required")
	}
	var candidate GroupCandidateBundle
	found := false
	err := store.withGroupState(ctx, groupID, false, func(state *persistentGroupState) error {
		if state.Candidate != nil && state.Candidate.Epoch == epoch {
			candidate, found = cloneGroupCandidateBundle(*state.Candidate), true
			return nil
		}
		for index := len(state.CandidateHistory) - 1; index >= 0; index-- {
			if state.CandidateHistory[index].Epoch == epoch {
				candidate, found = cloneGroupCandidateBundle(state.CandidateHistory[index]), true
				return nil
			}
		}
		return nil
	})
	return candidate, found, err
}

func (store *PersistentGroupStore) PutGroupCandidateCAS(ctx context.Context, groupID string, expectedEpoch, expectedCandidateSequence uint64, candidate GroupCandidateBundle) (GroupCandidateBundle, error) {
	var stored GroupCandidateBundle
	err := store.withGroupState(ctx, groupID, true, func(state *persistentGroupState) error {
		currentEpoch := uint64(0)
		if state.Candidate != nil {
			currentEpoch = state.Candidate.Epoch
		}
		currentPublicationSequence := uint64(0)
		if state.Published != nil {
			currentPublicationSequence = state.Published.PublicationSequence
		}
		if currentEpoch != expectedEpoch || candidate.Epoch <= expectedEpoch || candidate.Epoch <= currentPublicationSequence || len(state.Ledger) == 0 || len(state.AuthorityLedger) == 0 ||
			state.AuthorityLedger[len(state.AuthorityLedger)-1].Sequence != candidate.AuthorityLedgerSequence ||
			state.Ledger[len(state.Ledger)-1].Sequence != expectedCandidateSequence || candidate.CandidateLedgerSequence != expectedCandidateSequence {
			return ErrGroupAuthorityCandidateCAS
		}
		if err := validateGroupCandidateBundle(state.GroupID, candidate); err != nil {
			return err
		}
		head := state.Ledger[len(state.Ledger)-1]
		if head.Status != GroupShadowStatusCompiled || head.Bundle == nil || head.BundleArchived ||
			head.BundleGeneration != candidate.Bundle.Generation || head.RouteIntentGeneration != candidate.RouteIntentGeneration ||
			head.InventoryGeneration != candidate.InventoryGeneration || head.InventoryDigest != candidate.Record.InventoryDigest ||
			head.ActiveSlot == candidate.WorkerSlot || (head.ActiveSlot != "a" && head.ActiveSlot != "b") ||
			groupAuthorityCandidateDigest(*head.Bundle) != groupAuthorityCandidateDigest(candidate.Bundle) {
			return ErrGroupAuthorityCandidateCAS
		}
		stored = cloneGroupCandidateBundle(candidate)
		retainReplacedCandidate(state, stored.Epoch)
		state.Candidate = &stored
		return nil
	})
	return cloneGroupCandidateBundle(stored), err
}

// PutGroupCurrentLKGCandidateCAS replaces only the inactive candidate pointer
// from the exact immutable ledger entry backing CurrentAuthority. It is used
// when the newest shadow head is a no-healthy-active observation and therefore
// cannot safely produce a new route bundle. The current publication itself is
// byte-bound and is never modified by this transaction.
func (store *PersistentGroupStore) PutGroupCurrentLKGCandidateCAS(ctx context.Context, groupID string, expectedEpoch, expectedCandidateSequence, expectedPublicationSequence uint64, expectedPublishedDigest string, candidate GroupCandidateBundle) (GroupCandidateBundle, error) {
	var stored GroupCandidateBundle
	err := store.withGroupState(ctx, groupID, true, func(state *persistentGroupState) error {
		currentEpoch := uint64(0)
		if state.Candidate != nil {
			currentEpoch = state.Candidate.Epoch
		}
		if currentEpoch != expectedEpoch || state.Published == nil || len(state.AuthorityLedger) == 0 ||
			state.AuthorityLedger[len(state.AuthorityLedger)-1].Sequence != candidate.AuthorityLedgerSequence || state.Published.PublicationSequence != expectedPublicationSequence ||
			state.Published.Digest != expectedPublishedDigest || state.Published.CandidateLedgerSequence != expectedCandidateSequence ||
			expectedCandidateSequence == 0 || expectedCandidateSequence > uint64(len(state.Ledger)) || len(state.Ledger) == 0 {
			return ErrGroupAuthorityCandidateCAS
		}
		head := state.Ledger[expectedCandidateSequence-1]
		latest := state.Ledger[len(state.Ledger)-1]
		if state.Inventory == nil || latest.Status != GroupShadowStatusFailed || latest.FailureCode != GroupShadowFailureNoHealthyActive ||
			head.Sequence != expectedCandidateSequence || head.Status != GroupShadowStatusCompiled || head.Bundle == nil || head.BundleArchived ||
			head.BundleGeneration != state.Published.Bundle.Generation || state.Inventory.ActiveEpoch.Slot != candidate.CurrentWorkerSlot ||
			(state.Inventory.ActiveEpoch.Slot != "a" && state.Inventory.ActiveEpoch.Slot != "b") || candidate.CandidateLedgerSequence != expectedCandidateSequence ||
			candidate.Epoch <= currentEpoch || candidate.Epoch <= expectedPublicationSequence || candidate.CurrentRecord == nil ||
			candidate.CurrentRecord.BundleDigest != expectedPublishedDigest || candidate.CurrentRecord.Epoch != int64(expectedPublicationSequence) ||
			groupAuthorityCandidateDigest(*head.Bundle) != groupAuthorityCandidateDigest(candidate.Bundle) || candidate.WorkerSlot == candidate.CurrentWorkerSlot {
			return ErrGroupAuthorityCandidateCAS
		}
		if err := validateGroupCandidateBundle(state.GroupID, candidate); err != nil {
			return err
		}
		stored = cloneGroupCandidateBundle(candidate)
		retainReplacedCandidate(state, stored.Epoch)
		state.Candidate = &stored
		return nil
	})
	return cloneGroupCandidateBundle(stored), err
}

// PutGroupStagedCurrentLKGCandidateCAS binds an exact Worker release to an
// inactive slot while preserving the currently published route LKG. It cannot
// advance publication or select ordinary traffic; those are separate Guardian
// CAS transactions after a candidate-bound route canary succeeds.
func (store *PersistentGroupStore) PutGroupStagedCurrentLKGCandidateCAS(ctx context.Context, groupID string, expectedEpoch, expectedAuthoritySequence, expectedPublicationSequence, expectedRecoveryEpoch uint64, expectedPublishedDigest string, serving *GroupServingAuthorityWitness, candidate GroupCandidateBundle) (GroupCandidateBundle, error) {
	var stored GroupCandidateBundle
	err := store.withGroupState(ctx, groupID, true, func(state *persistentGroupState) error {
		currentEpoch := uint64(0)
		if state.Candidate != nil {
			currentEpoch = state.Candidate.Epoch
		}
		if currentEpoch != expectedEpoch {
			return groupCandidateCASConflict(fmt.Sprintf("store_candidate_epoch_mismatch expected=%d actual=%d", expectedEpoch, currentEpoch))
		}
		if state.Published == nil || len(state.AuthorityLedger) == 0 {
			return groupCandidateCASConflict("store_published_authority_unavailable")
		}
		actualAuthoritySequence := state.AuthorityLedger[len(state.AuthorityLedger)-1].Sequence
		if actualAuthoritySequence < expectedAuthoritySequence || !stagePublicationMatchesAuthority(*state.Published, GroupCandidateStageRequest{
			ExpectedPublicationSequence: expectedPublicationSequence, ExpectedRecoveryEpoch: expectedRecoveryEpoch,
			ExpectedPublishedBundleDigest: expectedPublishedDigest,
		}, serving) {
			return groupCandidateCASConflict(fmt.Sprintf("store_published_authority_mismatch expected_ledger=%d actual_ledger=%d expected_publication=%d actual_publication=%d expected_recovery=%d actual_recovery=%d expected_digest=%s actual_digest=%s",
				expectedAuthoritySequence, actualAuthoritySequence, expectedPublicationSequence, state.Published.PublicationSequence,
				expectedRecoveryEpoch, state.Published.RecoveryEpoch, expectedPublishedDigest, state.Published.Digest))
		}
		for _, audit := range state.AuthorityLedger[expectedAuthoritySequence:] {
			if !authorityAuditTailPreservesPublishedAuthority(audit, state.Published.Bundle.Generation) {
				return groupCandidateCASConflict(fmt.Sprintf("store_authority_audit_tail_changed_publication sequence=%d status=%s recovery=%d expected_generation=%s actual_generation=%s",
					audit.Sequence, audit.Status, audit.RecoveryEpoch, state.Published.Bundle.Generation, audit.LastPublishedBundleGeneration))
			}
		}
		if state.Published.CandidateLedgerSequence == 0 || state.Published.CandidateLedgerSequence > uint64(len(state.Ledger)) ||
			(candidate.AuthorityLedgerSequence != expectedAuthoritySequence && candidate.AuthorityLedgerSequence != actualAuthoritySequence) || candidate.CandidateLedgerSequence == 0 ||
			candidate.CandidateLedgerSequence > uint64(len(state.Ledger)) {
			return groupCandidateCASConflict(fmt.Sprintf("store_candidate_sequence_invalid published=%d candidate=%d ledger_length=%d candidate_authority=%d expected_authority=%d",
				state.Published.CandidateLedgerSequence, candidate.CandidateLedgerSequence, len(state.Ledger), candidate.AuthorityLedgerSequence, expectedAuthoritySequence))
		}
		if candidate.Epoch <= currentEpoch || candidate.Epoch <= state.Published.PublicationSequence || candidate.CurrentRecord == nil || candidate.CurrentBundle == nil ||
			candidate.CurrentRecord.BundleDigest != state.Published.Digest || candidate.CurrentRecord.Epoch != int64(state.Published.PublicationSequence) ||
			candidate.CurrentWorkerSlot == candidate.WorkerSlot || !candidateHasStagedWorkerIdentity(candidate) {
			return groupCandidateCASConflict(fmt.Sprintf("store_candidate_identity_invalid candidate_epoch=%d current_epoch=%d publication=%d record_present=%t bundle_present=%t record_digest=%s expected_digest=%s record_epoch=%d expected_record_epoch=%d current_slot=%s worker_slot=%s",
				candidate.Epoch, currentEpoch, expectedPublicationSequence, candidate.CurrentRecord != nil, candidate.CurrentBundle != nil,
				candidateCurrentRecordDigest(candidate), state.Published.Digest, candidateCurrentRecordEpoch(candidate), state.Published.PublicationSequence,
				candidate.CurrentWorkerSlot, candidate.WorkerSlot))
		}
		head := state.Ledger[state.Published.CandidateLedgerSequence-1]
		if serving != nil {
			if serving.Validate() != nil || !servingAuthorityWitnessesEqual(serving, candidate.ServingAuthority) {
				return groupCandidateCASConflict("store_serving_authority_witness_invalid")
			}
			if candidate.CandidateLedgerSequence != state.Published.CandidateLedgerSequence ||
				serving.WorkerSlot != candidate.CurrentWorkerSlot ||
				(!servingAuthorityMatchesCurrentPublication(serving.BundleVersion, *state.Published) &&
					!servingAuthorityCanUsePublicationRefresh(serving.BundleVersion, state.Published.Bundle.Generation,
						state.Published.PublicationSequence, state.Published.RecoveryEpoch, candidate.CurrentWorkerSlot)) {
				return groupCandidateCASConflict(fmt.Sprintf("store_serving_authority_current_mismatch version=%s current_version=%s expected_slot=%s actual_slot=%s",
					serving.BundleVersion, state.Published.Bundle.Version, candidate.CurrentWorkerSlot, serving.WorkerSlot))
			}
			head = state.Ledger[state.Published.CandidateLedgerSequence-1]
		} else if candidate.ServingAuthority != nil || candidate.CandidateLedgerSequence != state.Published.CandidateLedgerSequence {
			return groupCandidateCASConflict("store_bootstrap_candidate_binding_invalid")
		}
		if head.Sequence != candidate.CandidateLedgerSequence || head.Status != GroupShadowStatusCompiled || head.Bundle == nil || head.BundleArchived ||
			head.BundleGeneration != candidate.Bundle.Generation || head.RouteIntentGeneration != candidate.RouteIntentGeneration ||
			head.InventoryGeneration != candidate.InventoryGeneration || head.InventoryDigest != candidate.Record.InventoryDigest ||
			groupAuthorityCandidateDigest(*head.Bundle) != groupAuthorityCandidateDigest(candidate.Bundle) {
			return groupCandidateCASConflict(fmt.Sprintf("store_candidate_head_mismatch expected_sequence=%d actual_sequence=%d status=%s bundle_present=%t archived=%t expected_generation=%s actual_generation=%s expected_route_intent=%s actual_route_intent=%s expected_inventory_generation=%s actual_inventory_generation=%s expected_inventory_digest=%s actual_inventory_digest=%s",
				candidate.CandidateLedgerSequence, head.Sequence, head.Status, head.Bundle != nil, head.BundleArchived, candidate.Bundle.Generation,
				head.BundleGeneration, candidate.RouteIntentGeneration, head.RouteIntentGeneration, candidate.InventoryGeneration,
				head.InventoryGeneration, candidate.Record.InventoryDigest, head.InventoryDigest))
		}
		if signedGroupBundleDigest(*candidate.CurrentBundle) != state.Published.Digest {
			return groupCandidateCASConflict(fmt.Sprintf("store_current_bundle_digest_mismatch expected=%s actual=%s",
				state.Published.Digest, signedGroupBundleDigest(*candidate.CurrentBundle)))
		}
		if err := validateGroupCandidateBundle(state.GroupID, candidate); err != nil {
			return err
		}
		stored = cloneGroupCandidateBundle(candidate)
		retainReplacedCandidate(state, stored.Epoch)
		state.Candidate = &stored
		return nil
	})
	return cloneGroupCandidateBundle(stored), err
}

// FenceGroupCandidateCAS retires only an inactive candidate that is explicitly
// identified by its epoch and failed worker source. This also covers a stale
// candidate pointer superseded by a later publication or LKG refresh. The
// bundle remains in the bounded candidate history for audit and recovery,
// while the current pointer is cleared so a subsequent worker atom can stage
// from the exact published authority without inheriting a stale candidate
// epoch.
func (store *PersistentGroupStore) FenceGroupCandidateCAS(ctx context.Context, groupID string, expectedAuthoritySequence, expectedPublicationSequence, expectedRecoveryEpoch uint64, expectedPublishedDigest string, expectedCandidateEpoch uint64, expectedWorkerSourceSHA string) (GroupCandidateRecoveryReceipt, error) {
	var receipt GroupCandidateRecoveryReceipt
	err := store.withGroupState(ctx, groupID, true, func(state *persistentGroupState) error {
		if state.Published == nil || len(state.AuthorityLedger) == 0 {
			return groupCandidateCASConflict("store_candidate_recovery_target_unavailable")
		}
		actualAuthoritySequence := uint64(len(state.AuthorityLedger))
		if actualAuthoritySequence < expectedAuthoritySequence || state.Published.PublicationSequence != expectedPublicationSequence ||
			state.Published.RecoveryEpoch != expectedRecoveryEpoch || state.Published.Digest != expectedPublishedDigest {
			return groupCandidateCASConflict(fmt.Sprintf("store_candidate_recovery_authority_mismatch expected_ledger=%d actual_ledger=%d expected_publication=%d actual_publication=%d expected_recovery=%d actual_recovery=%d",
				expectedAuthoritySequence, actualAuthoritySequence, expectedPublicationSequence, state.Published.PublicationSequence,
				expectedRecoveryEpoch, state.Published.RecoveryEpoch))
		}
		for _, audit := range state.AuthorityLedger[expectedAuthoritySequence:] {
			if !authorityAuditTailPreservesPublishedAuthority(audit, state.Published.Bundle.Generation) {
				return groupCandidateCASConflict("store_candidate_recovery_authority_tail_changed")
			}
		}
		if state.Candidate == nil {
			for index := len(state.CandidateHistory) - 1; index >= 0; index-- {
				candidate := state.CandidateHistory[index]
				if candidate.Epoch == expectedCandidateEpoch && candidate.WorkerSourceSHA == expectedWorkerSourceSHA &&
					validatePersistentCandidateBinding(*state, state.GroupID, candidate) == nil {
					receipt = GroupCandidateRecoveryReceipt{
						Schema: GroupCandidateRecoveryReceiptSchemaV1, GroupID: state.GroupID,
						FencedCandidateEpoch: candidate.Epoch, FencedWorkerSourceSHA: candidate.WorkerSourceSHA,
						CurrentPublicationSequence: state.Published.PublicationSequence, CurrentRecoveryEpoch: state.Published.RecoveryEpoch,
						PublishedBundleDigest: state.Published.Digest, CandidateCleared: true,
					}
					return nil
				}
			}
			return groupCandidateCASConflict("store_candidate_recovery_candidate_missing")
		}
		candidate := *state.Candidate
		if candidate.Epoch != expectedCandidateEpoch || candidate.WorkerSourceSHA != expectedWorkerSourceSHA ||
			validatePersistentCandidateBinding(*state, state.GroupID, candidate) != nil {
			return groupCandidateCASConflict("store_candidate_recovery_candidate_identity_mismatch")
		}
		retainReplacedCandidate(state, candidate.Epoch+1)
		state.Candidate = nil
		receipt = GroupCandidateRecoveryReceipt{
			Schema: GroupCandidateRecoveryReceiptSchemaV1, GroupID: state.GroupID,
			FencedCandidateEpoch: candidate.Epoch, FencedWorkerSourceSHA: candidate.WorkerSourceSHA,
			CurrentPublicationSequence: state.Published.PublicationSequence, CurrentRecoveryEpoch: state.Published.RecoveryEpoch,
			PublishedBundleDigest: state.Published.Digest, CandidateCleared: true,
		}
		return nil
	})
	return receipt, err
}

func candidateCurrentRecordDigest(candidate GroupCandidateBundle) string {
	if candidate.CurrentRecord == nil {
		return ""
	}
	return candidate.CurrentRecord.BundleDigest
}

func candidateCurrentRecordEpoch(candidate GroupCandidateBundle) int64 {
	if candidate.CurrentRecord == nil {
		return 0
	}
	return candidate.CurrentRecord.Epoch
}

func retainReplacedCandidate(state *persistentGroupState, nextEpoch uint64) {
	if state == nil || state.Candidate == nil || state.Candidate.Epoch == nextEpoch {
		return
	}
	state.CandidateHistory = append(state.CandidateHistory, cloneGroupCandidateBundle(*state.Candidate))
	if len(state.CandidateHistory) > retainedGroupCandidateBundles {
		state.CandidateHistory = append([]GroupCandidateBundle(nil), state.CandidateHistory[len(state.CandidateHistory)-retainedGroupCandidateBundles:]...)
	}
}

func persistentCandidateByEpoch(state *persistentGroupState, epoch uint64) (*GroupCandidateBundle, bool) {
	if state == nil || epoch == 0 {
		return nil, false
	}
	if state.Candidate != nil && state.Candidate.Epoch == epoch {
		return state.Candidate, true
	}
	for index := len(state.CandidateHistory) - 1; index >= 0; index-- {
		if state.CandidateHistory[index].Epoch == epoch {
			return &state.CandidateHistory[index], true
		}
	}
	return nil, false
}

func (store *PersistentGroupStore) ReadGroupAuthorityStatus(ctx context.Context, groupID string) (AuthorityGroupStoreSnapshot, error) {
	summary, err := store.readGroupSummary(ctx, groupID)
	return cloneAuthorityGroupStoreSnapshot(summary.status), err
}

func (store *PersistentGroupStore) AppendGroupAuthorityCAS(ctx context.Context, groupID string, expectedSequence, expectedCandidateSequence uint64,
	entry GroupAuthorityLedgerEntry, signed *model.EdgeRouteBundle) (GroupAuthorityLedgerEntry, error) {
	if entry.RecoveryEpoch != 0 || entry.RecoveryReason != "" {
		return GroupAuthorityLedgerEntry{}, errors.New("edge-control normal publication cannot carry recovery authority")
	}
	var appended GroupAuthorityLedgerEntry
	err := store.withGroupState(ctx, groupID, true, func(state *persistentGroupState) error {
		var candidate *GroupShadowLedgerEntry
		if expectedCandidateSequence > 0 {
			if len(state.Ledger) == 0 || state.Ledger[len(state.Ledger)-1].Sequence != expectedCandidateSequence {
				return ErrGroupAuthorityCandidateCAS
			}
			value := cloneGroupShadowLedgerEntry(state.Ledger[len(state.Ledger)-1])
			candidate = &value
		}
		var current *GroupPublishedBundle
		if state.Published != nil {
			value := cloneGroupPublishedBundle(*state.Published)
			current = &value
		}
		var next *GroupPublishedBundle
		var err error
		appended, next, err = prepareGroupAuthorityAppend(state.GroupID, expectedSequence, state.AuthorityLedger, current, candidate, entry, signed)
		if err != nil {
			return err
		}
		state.AuthorityLedger = append(state.AuthorityLedger, appended)
		if next != nil {
			// A candidate is compiled and signed against one immutable route
			// generation. A configuration publication must be able to supersede
			// that generation independently of an in-flight Worker release; the
			// Worker can only be promoted after it is staged again against the new
			// authority. Retire both pointers atomically so stale code state cannot
			// reject an otherwise valid configuration CAS during state validation.
			if current != nil && current.Bundle.Generation != next.Bundle.Generation {
				state.Candidate = nil
				state.CandidateHistory = nil
			}
			state.Published = next
		}
		return nil
	})
	return appended, err
}

func (store *PersistentGroupStore) PromoteGroupCandidateCAS(ctx context.Context, groupID string, request GroupPromotionRequest,
	entry GroupAuthorityLedgerEntry, signed model.EdgeRouteBundle) (GroupAuthorityLedgerEntry, error) {
	var appended GroupAuthorityLedgerEntry
	err := store.withGroupState(ctx, groupID, true, func(state *persistentGroupState) error {
		candidateBundle, candidateExists := persistentCandidateByEpoch(state, request.ExpectedCandidateEpoch)
		if state.Published == nil || !candidateExists || len(state.AuthorityLedger) == 0 ||
			uint64(len(state.AuthorityLedger)) < request.ExpectedAuthoritySequence ||
			state.Published.PublicationSequence < request.ExpectedPublicationSequence || state.Published.RecoveryEpoch < request.ExpectedRecoveryEpoch ||
			candidateBundle.Record.RecordDigest != request.CandidateRecordDigest ||
			candidateBundle.WorkerSlot != request.CandidateWorkerSlot || candidateBundle.Bundle.Generation != request.CandidateBundleGeneration ||
			candidateBundle.AuthorityLedgerSequence != request.ExpectedAuthoritySequence || candidateBundle.CurrentBundle == nil ||
			candidateBundle.CurrentRecord == nil || candidateBundle.CurrentRecord.BundleDigest != request.ExpectedPublishedBundleDigest ||
			!sameGroupBundleGeneration(state.Published.Bundle, *candidateBundle.CurrentBundle) {
			return ErrGroupAuthorityCASConflict
		}
		if state.Published.PublicationSequence == request.ExpectedPublicationSequence && state.Published.Digest != request.ExpectedPublishedBundleDigest {
			return ErrGroupAuthorityCASConflict
		}
		for _, audit := range state.AuthorityLedger[request.ExpectedAuthoritySequence:] {
			if !authorityAuditTailPreservesPublishedAuthority(audit, candidateBundle.CurrentBundle.Generation) {
				return ErrGroupAuthorityCASConflict
			}
		}
		candidateSequence := candidateBundle.CandidateLedgerSequence
		if candidateSequence == 0 || candidateSequence > uint64(len(state.Ledger)) {
			return ErrGroupAuthorityCandidateCAS
		}
		candidate := cloneGroupShadowLedgerEntry(state.Ledger[candidateSequence-1])
		if candidate.Sequence != candidateSequence || candidate.Bundle == nil || candidate.BundleArchived ||
			groupAuthorityCandidateDigest(*candidate.Bundle) != groupAuthorityCandidateDigest(candidateBundle.Bundle) {
			return ErrGroupAuthorityCandidateCAS
		}
		current := cloneGroupPublishedBundle(*state.Published)
		var next *GroupPublishedBundle
		var err error
		currentAuthoritySequence := uint64(len(state.AuthorityLedger))
		appended, next, err = prepareGroupAuthorityAppend(state.GroupID, currentAuthoritySequence, state.AuthorityLedger, &current, &candidate, entry, &signed)
		if err != nil {
			return err
		}
		state.AuthorityLedger = append(state.AuthorityLedger, appended)
		state.Published = next
		return nil
	})
	return appended, err
}

func (store *PersistentGroupStore) ReadGroupRecoveryTarget(ctx context.Context, groupID, generation string) (GroupAuthorityState, GroupShadowLedgerEntry, uint64, error) {
	generation = strings.TrimSpace(generation)
	if generation == "" {
		return GroupAuthorityState{}, GroupShadowLedgerEntry{}, 0, errors.New("edge-control recovery target generation is required")
	}
	var authority GroupAuthorityState
	var candidate GroupShadowLedgerEntry
	var recoveryEpoch uint64
	err := store.withGroupState(ctx, groupID, false, func(state *persistentGroupState) error {
		if len(state.AuthorityLedger) == 0 || state.Published == nil {
			return errors.New("edge-control recovery authority is unavailable")
		}
		authority.LedgerHead = state.AuthorityLedger[len(state.AuthorityLedger)-1]
		authority.LedgerExists = true
		authority.Published = cloneGroupPublishedBundle(*state.Published)
		authority.PublishedExists = true
		targetCandidateSequence := uint64(0)
		targetBundleGeneration := ""
		for _, entry := range state.AuthorityLedger {
			if entry.RecoveryEpoch > recoveryEpoch {
				recoveryEpoch = entry.RecoveryEpoch
			}
			// A base generation can be shared by many publications. Recovery
			// callers that have a Front activation witness must be able to name
			// the exact immutable publication (generation.pN.rM), otherwise a
			// retry can silently select the failed candidate again. Normal
			// publication rows carry a zero RecoveryEpoch, so their effective
			// version inherits the latest monotonic recovery epoch.
			entryVersion := groupPublicationVersion(entry.BundleGeneration, entry.Sequence, recoveryEpoch)
			if entry.Status == GroupAuthorityStatusPublished &&
				(entry.BundleGeneration == generation || entryVersion == generation) {
				targetCandidateSequence = entry.CandidateLedgerSequence
				targetBundleGeneration = entry.BundleGeneration
			}
		}
		if targetCandidateSequence == 0 || targetCandidateSequence > uint64(len(state.Ledger)) {
			return errors.New("edge-control recovery target was never published")
		}
		candidate = cloneGroupShadowLedgerEntry(state.Ledger[targetCandidateSequence-1])
		if candidate.Status != GroupShadowStatusCompiled || candidate.BundleGeneration != targetBundleGeneration {
			return errors.New("edge-control recovery target candidate is invalid")
		}
		// Candidate bundles are compacted independently of the authority ledger.
		// A previously published bundle remains a valid recovery source even when
		// its shadow candidate payload has been archived. Rehydrate only the exact
		// published generation; never use a different candidate or current intent.
		if candidate.Bundle == nil {
			if !candidate.BundleArchived || state.Published.Bundle.Generation != targetBundleGeneration {
				return errors.New("edge-control recovery target candidate is unavailable")
			}
			bundle := cloneEdgeRouteBundle(state.Published.Bundle)
			candidate.Bundle = &bundle
		}
		return nil
	})
	return authority, candidate, recoveryEpoch, err
}

// RecoverPublishedLKG renews only the exact bundle already referenced by the
// durable published pointer. It is independent of the shadow candidate payload
// so candidate compaction or a failed compiler audit cannot strand serving
// traffic behind an expired validity window.
func (store *PersistentGroupStore) RecoverPublishedLKG(ctx context.Context, groupID string, expectedSequence, expectedRecoveryEpoch uint64,
	generation string, signed model.EdgeRouteBundle, reason string, recordedAt time.Time) (GroupAuthorityLedgerEntry, error) {
	groupID = normalizeGroupID(groupID)
	generation = strings.TrimSpace(generation)
	reason = strings.TrimSpace(reason)
	if groupID == "" || generation == "" || signed.Generation != generation || reason == "" || recordedAt.IsZero() {
		return GroupAuthorityLedgerEntry{}, errors.New("edge-control published LKG recovery input is invalid")
	}
	var appended GroupAuthorityLedgerEntry
	err := store.withGroupState(ctx, groupID, true, func(state *persistentGroupState) error {
		if state.Published == nil || state.Published.PublicationSequence != expectedSequence ||
			state.Published.RecoveryEpoch != expectedRecoveryEpoch || state.Published.Bundle.Generation != generation {
			return ErrGroupAuthorityPublishedPointerCAS
		}
		currentRecoveryEpoch := uint64(0)
		for _, previous := range state.AuthorityLedger {
			if previous.RecoveryEpoch > currentRecoveryEpoch {
				currentRecoveryEpoch = previous.RecoveryEpoch
			}
		}
		if currentRecoveryEpoch != expectedRecoveryEpoch {
			return ErrGroupAuthorityRecoveryEpochCAS
		}
		for _, audit := range state.AuthorityLedger[expectedSequence:] {
			if audit.Status != GroupAuthorityStatusFailed || audit.RecoveryEpoch != 0 ||
				audit.LastPublishedBundleGeneration != state.Published.Bundle.Generation {
				return ErrGroupAuthorityAuditTailCAS
			}
		}
		candidateSequence := state.Published.CandidateLedgerSequence
		if candidateSequence == 0 || candidateSequence > uint64(len(state.Ledger)) {
			return ErrGroupAuthorityCandidateCAS
		}
		candidate := cloneGroupShadowLedgerEntry(state.Ledger[candidateSequence-1])
		if candidate.Status != GroupShadowStatusCompiled || candidate.BundleGeneration != generation {
			return ErrGroupAuthorityCandidateCAS
		}
		if candidate.Bundle == nil {
			if !candidate.BundleArchived {
				return ErrGroupAuthorityCandidateCAS
			}
			bundle := cloneEdgeRouteBundle(state.Published.Bundle)
			candidate.Bundle = &bundle
		}
		previousPublished := GroupAuthorityLedgerEntry{}
		foundPublished := false
		for index := len(state.AuthorityLedger) - 1; index >= 0; index-- {
			entry := state.AuthorityLedger[index]
			if entry.Status == GroupAuthorityStatusPublished && entry.BundleGeneration == generation {
				previousPublished = entry
				foundPublished = true
				break
			}
		}
		if !foundPublished {
			return ErrGroupAuthorityCandidateCAS
		}
		entry := GroupAuthorityLedgerEntry{
			Schema: GroupAuthorityLedgerSchemaV1, GroupID: groupID, Status: GroupAuthorityStatusPublished,
			CandidateLedgerSequence: candidateSequence, RouteIntentGeneration: previousPublished.RouteIntentGeneration,
			InventoryGeneration: previousPublished.InventoryGeneration, BundleGeneration: signed.Generation,
			LastPublishedBundleGeneration: signed.Generation, PublishedBundleDigest: signedGroupBundleDigest(signed),
			SigningKeyID: signed.KeyID, RecoveryEpoch: expectedRecoveryEpoch + 1, RecoveryReason: reason,
			Authority: "edge-control", PublicationEnabled: true, RecordedAt: recordedAt.UTC(),
		}
		current := cloneGroupPublishedBundle(*state.Published)
		var next *GroupPublishedBundle
		var err error
		appended, next, err = prepareGroupAuthorityAppend(state.GroupID, uint64(len(state.AuthorityLedger)), state.AuthorityLedger, &current, &candidate, entry, &signed)
		if err != nil {
			return err
		}
		state.AuthorityLedger = append(state.AuthorityLedger, appended)
		state.Published = next
		return nil
	})
	return appended, err
}

func (store *PersistentGroupStore) RecoverGroupAuthorityCAS(ctx context.Context, groupID string, expectedSequence, expectedRecoveryEpoch uint64,
	entry GroupAuthorityLedgerEntry, signed model.EdgeRouteBundle) (GroupAuthorityLedgerEntry, error) {
	if entry.RecoveryEpoch != expectedRecoveryEpoch+1 || strings.TrimSpace(entry.RecoveryReason) == "" {
		return GroupAuthorityLedgerEntry{}, errors.New("edge-control recovery entry is invalid")
	}
	var appended GroupAuthorityLedgerEntry
	err := store.withGroupState(ctx, groupID, true, func(state *persistentGroupState) error {
		currentRecoveryEpoch := uint64(0)
		for _, previous := range state.AuthorityLedger {
			if previous.RecoveryEpoch > currentRecoveryEpoch {
				currentRecoveryEpoch = previous.RecoveryEpoch
			}
		}
		if currentRecoveryEpoch != expectedRecoveryEpoch {
			return ErrGroupAuthorityCASConflict
		}
		if state.Published == nil || state.Published.PublicationSequence != expectedSequence ||
			state.Published.RecoveryEpoch != expectedRecoveryEpoch {
			return ErrGroupAuthorityCASConflict
		}
		for _, audit := range state.AuthorityLedger[expectedSequence:] {
			if audit.Status != GroupAuthorityStatusFailed || audit.RecoveryEpoch != 0 ||
				audit.LastPublishedBundleGeneration != state.Published.Bundle.Generation {
				return ErrGroupAuthorityCASConflict
			}
		}
		candidateSequence := entry.CandidateLedgerSequence
		if candidateSequence == 0 || candidateSequence > uint64(len(state.Ledger)) {
			return ErrGroupAuthorityCandidateCAS
		}
		previouslyPublished := false
		for _, previous := range state.AuthorityLedger {
			if previous.Status == GroupAuthorityStatusPublished && previous.CandidateLedgerSequence == candidateSequence && previous.BundleGeneration == signed.Generation {
				previouslyPublished = true
				break
			}
		}
		if !previouslyPublished {
			return ErrGroupAuthorityCandidateCAS
		}
		candidate := cloneGroupShadowLedgerEntry(state.Ledger[candidateSequence-1])
		if candidate.Bundle == nil {
			if !candidate.BundleArchived || state.Published == nil ||
				candidate.BundleGeneration != state.Published.Bundle.Generation || signed.Generation != state.Published.Bundle.Generation {
				return ErrGroupAuthorityCandidateCAS
			}
			bundle := cloneEdgeRouteBundle(state.Published.Bundle)
			candidate.Bundle = &bundle
		}
		var current *GroupPublishedBundle
		if state.Published != nil {
			value := cloneGroupPublishedBundle(*state.Published)
			current = &value
		}
		var next *GroupPublishedBundle
		var err error
		currentAuthoritySequence := uint64(len(state.AuthorityLedger))
		appended, next, err = prepareGroupAuthorityAppend(state.GroupID, currentAuthoritySequence, state.AuthorityLedger, current, &candidate, entry, &signed)
		if err != nil {
			return err
		}
		state.AuthorityLedger = append(state.AuthorityLedger, appended)
		state.Published = next
		return nil
	})
	return appended, err
}

func (store *PersistentGroupStore) AuthorityHistory(ctx context.Context, groupID string) ([]GroupAuthorityLedgerEntry, error) {
	var history []GroupAuthorityLedgerEntry
	err := store.withGroupState(ctx, groupID, false, func(state *persistentGroupState) error {
		history = append([]GroupAuthorityLedgerEntry(nil), state.AuthorityLedger...)
		return nil
	})
	return history, err
}

func (store *PersistentGroupStore) groupStatePath(groupID string) string {
	digest := sha256.Sum256([]byte(normalizeGroupID(groupID)))
	return filepath.Join(store.root, "group-"+hex.EncodeToString(digest[:])+".json")
}

func (store *PersistentGroupStore) withGroupState(ctx context.Context, groupID string, write bool, fn func(*persistentGroupState) error) error {
	if store == nil || strings.TrimSpace(store.root) == "" {
		return errors.New("edge-control persistent group store is nil")
	}
	if ctx == nil {
		return errors.New("edge-control persistent group store context is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	groupID = normalizeGroupID(groupID)
	if groupID == "" {
		return errors.New("edge-control persistent group id is required")
	}
	if fn == nil {
		return errors.New("edge-control persistent group transaction is nil")
	}
	statePath := store.groupStatePath(groupID)
	lockPath := statePath + ".lock"
	lockFile, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("open edge-control group lock: %w", err)
	}
	defer lockFile.Close()
	if info, err := lockFile.Stat(); err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o007 != 0 {
		return errors.New("edge-control group lock must be a private regular file")
	}
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX); err != nil {
		return fmt.Errorf("lock edge-control group state: %w", err)
	}
	defer func() { _ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN) }()
	if err := ctx.Err(); err != nil {
		return err
	}

	state, err := store.readGroupStateSnapshot(statePath, groupID, write)
	if err != nil {
		return err
	}
	var before *GroupPublishedBundle
	if write && state.Published != nil {
		copy := cloneGroupPublishedBundle(*state.Published)
		before = &copy
	}
	required := state.PendingRootsRequired
	originalsFromSequence := state.PublicationOriginalsFromSequence
	if err := fn(&state); err != nil {
		return err
	}
	if !write {
		return nil
	}
	if required && !state.PendingRootsRequired {
		return ErrGroupPendingRoot
	}
	if originalsFromSequence != 0 && originalsFromSequence != state.PublicationOriginalsFromSequence {
		return ErrGroupPublicationOriginal
	}
	if err := store.retainGroupPublicationOriginal(ctx, before, &state); err != nil {
		return err
	}
	if state.PendingRootsRequired && state.Published != nil && (before == nil || !sameGroupCompileValue(before, state.Published)) {
		return ErrGroupPendingRoot
	}
	compactPersistentGroupState(&state)
	state.Revision++
	if hasCompactablePersistentBundles(&state) {
		limit := maxPersistentGroupStateBytes
		if store.groupUsesCompression(groupID) {
			limit = maxDecodedPersistentGroupStateBytes
		}
		if err := compactPersistentGroupStateForLimit(&state, limit); err != nil {
			return err
		}
	}
	if err := store.writeGroupState(statePath, state); err != nil {
		return err
	}
	store.cacheGroupSummary(groupID, state)
	return nil
}

func (store *PersistentGroupStore) readGroupSummary(ctx context.Context, groupID string) (persistentGroupSummary, error) {
	if ctx == nil {
		return persistentGroupSummary{}, errors.New("edge-control group summary context is nil")
	}
	if err := ctx.Err(); err != nil {
		return persistentGroupSummary{}, err
	}
	groupID = normalizeGroupID(groupID)
	if cached, found := store.cachedGroupSummary(groupID); found {
		return cached, nil
	}
	var summary persistentGroupSummary
	err := store.withGroupState(ctx, groupID, false, func(state *persistentGroupState) error {
		summary = store.summarizePersistentGroupState(*state)
		// Publish under the group lock so a cold read cannot overwrite a
		// newer writer's serving projection after releasing the lock.
		store.summaryMu.Lock()
		store.summaries[groupID] = summary
		store.summaryMu.Unlock()
		return nil
	})
	if err != nil {
		return persistentGroupSummary{}, err
	}
	return summary, nil
}

func (store *PersistentGroupStore) cachedGroupSummary(groupID string) (persistentGroupSummary, bool) {
	store.summaryMu.RLock()
	summary, found := store.summaries[groupID]
	store.summaryMu.RUnlock()
	return summary, found
}

func (store *PersistentGroupStore) cacheGroupSummary(groupID string, state persistentGroupState) {
	summary := store.summarizePersistentGroupState(state)
	store.summaryMu.Lock()
	store.summaries[groupID] = summary
	store.summaryMu.Unlock()
}

func (store *PersistentGroupStore) summarizePersistentGroupState(state persistentGroupState) persistentGroupSummary {
	var out persistentGroupSummary
	if state.Inventory != nil {
		out.status.Inventory = inventoryWithProducer(*state.Inventory, state.InventoryProducer, store.deferInventoryEpochWrite)
		out.status.InventoryExists = true
		out.stage.Inventory = inventoryWithProducer(*state.Inventory, state.InventoryProducer, store.deferInventoryEpochWrite)
		out.stage.InventoryExists = true
	}
	if state.InventoryProducer != nil {
		out.status.Producer = cloneGroupInventoryProducerState(*state.InventoryProducer)
		out.status.ProducerExists = true
	}
	if len(state.AuthorityLedger) > 0 {
		out.status.Authority.LedgerHead = state.AuthorityLedger[len(state.AuthorityLedger)-1]
		out.status.Authority.LedgerExists = true
		out.stage.Authority.LedgerHead = out.status.Authority.LedgerHead
		out.stage.Authority.LedgerExists = true
	}
	if state.Published != nil {
		published := cloneGroupPublishedBundle(*state.Published)
		out.status.Authority.Published, out.status.Authority.PublishedExists = published, true
		out.stage.Authority.Published, out.stage.Authority.PublishedExists = cloneGroupPublishedBundle(published), true
		sequence := published.CandidateLedgerSequence
		if sequence > 0 && sequence <= uint64(len(state.Ledger)) {
			out.stage.PublishedCandidate = cloneGroupShadowLedgerEntry(state.Ledger[sequence-1])
		}
	}
	if state.Candidate != nil {
		out.status.Candidate, out.status.CandidateExists = cloneGroupCandidateBundle(*state.Candidate), true
		out.stage.Candidate, out.stage.CandidateExists = cloneGroupCandidateBundle(*state.Candidate), true
	}
	return out
}

func cloneAuthorityGroupStoreSnapshot(value AuthorityGroupStoreSnapshot) AuthorityGroupStoreSnapshot {
	if value.InventoryExists {
		value.Inventory = cloneGroupInventorySnapshot(value.Inventory)
	}
	if value.ProducerExists {
		value.Producer = cloneGroupInventoryProducerState(value.Producer)
	}
	if value.Authority.PublishedExists {
		value.Authority.Published = cloneGroupPublishedBundle(value.Authority.Published)
	}
	if value.CandidateExists {
		value.Candidate = cloneGroupCandidateBundle(value.Candidate)
	}
	return value
}

func cloneGroupCandidateStageSnapshot(value GroupCandidateStageSnapshot) GroupCandidateStageSnapshot {
	if value.Authority.PublishedExists {
		value.Authority.Published = cloneGroupPublishedBundle(value.Authority.Published)
	}
	if value.CandidateExists {
		value.Candidate = cloneGroupCandidateBundle(value.Candidate)
	}
	if value.InventoryExists {
		value.Inventory = cloneGroupInventorySnapshot(value.Inventory)
	}
	value.PublishedCandidate = cloneGroupShadowLedgerEntry(value.PublishedCandidate)
	return value
}

func (store *PersistentGroupStore) readGroupState(path, groupID string) (persistentGroupState, error) {
	return store.readGroupStateSnapshot(path, groupID, true)
}

// The cache is only a decoding optimization: every transaction still locks,
// checks permissions and reads the durable bytes. Equality preserves detection
// of in-place corruption, atomic replacements and writes from another process.
func (store *PersistentGroupStore) readGroupStateSnapshot(path, groupID string, mutable bool) (persistentGroupState, error) {
	file, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return persistentGroupState{Schema: persistentGroupStateSchemaV1, GroupID: groupID}, nil
		}
		return persistentGroupState{}, fmt.Errorf("read edge-control group state: %w", err)
	}
	defer file.Close()
	info, err := file.Stat()
	link, linkErr := os.Lstat(path)
	if err != nil || linkErr != nil || !info.Mode().IsRegular() || link.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0o007 != 0 || !os.SameFile(info, link) {
		return persistentGroupState{}, errors.New("edge-control group state must be a private regular file")
	}
	if info.Size() == 0 || info.Size() > maxPersistentGroupStateBytes {
		return persistentGroupState{}, errors.New("edge-control group state size is invalid")
	}
	// Hash durable bytes with constant auxiliary memory. Holding both a raw
	// 96 MiB file and its decoded ledger made routine writes exceed pod limits.
	hash := sha256.New()
	count, err := io.Copy(hash, io.LimitReader(file, maxPersistentGroupStateBytes+1))
	if err != nil || count != info.Size() {
		return persistentGroupState{}, errors.New("edge-control group state changed while reading")
	}
	var fingerprint [sha256.Size]byte
	copy(fingerprint[:], hash.Sum(nil))
	store.stateMu.Lock()
	cached, found := store.validated[groupID]
	store.stateMu.Unlock()
	if found && fingerprint == cached.fingerprint {
		if mutable {
			return clonePersistentGroupState(cached.state), nil
		}
		return cached.state, nil
	}
	if _, err = file.Seek(0, io.SeekStart); err != nil {
		return persistentGroupState{}, err
	}
	hash.Reset()
	encoded := bufio.NewReader(io.TeeReader(io.LimitReader(file, maxPersistentGroupStateBytes+1), hash))
	magic, err := encoded.Peek(2)
	if err != nil {
		return persistentGroupState{}, errors.New("edge-control group state encoding is invalid")
	}
	compressed := magic[0] == 0x1f && magic[1] == 0x8b
	var input io.Reader = encoded
	limit := int64(maxPersistentGroupStateBytes)
	if compressed {
		reader, err := gzip.NewReader(encoded)
		if err != nil {
			return persistentGroupState{}, errors.New("edge-control compressed state header is invalid")
		}
		defer reader.Close()
		reader.Multistream(false)
		input, limit = reader, maxDecodedPersistentGroupStateBytes
	}
	bounded := &io.LimitedReader{R: input, N: limit + 1}
	decoder := json.NewDecoder(bounded)
	decoder.DisallowUnknownFields()
	var state persistentGroupState
	if err := decoder.Decode(&state); err != nil {
		return persistentGroupState{}, fmt.Errorf("decode edge-control group state: %w", err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return persistentGroupState{}, errors.New("edge-control group state contains trailing data")
	}
	if bounded.N <= 0 {
		return persistentGroupState{}, errors.New("edge-control decoded group state exceeds bound")
	}
	if _, err := encoded.Peek(1); !errors.Is(err, io.EOF) {
		return persistentGroupState{}, errors.New("edge-control encoded group state contains trailing data")
	}
	if !bytes.Equal(hash.Sum(nil), fingerprint[:]) {
		return persistentGroupState{}, errors.New("edge-control group state changed while decoding")
	}
	if err := validatePersistentGroupState(state, groupID); err != nil {
		return persistentGroupState{}, err
	}
	store.stateMu.Lock()
	store.compressedGroups[groupID] = compressed
	store.stateMu.Unlock()
	if mutable {
		return state, nil
	}
	store.cacheValidatedGroupState(groupID, fingerprint, state)
	return state, nil
}

func (store *PersistentGroupStore) cacheValidatedGroupState(groupID string, fingerprint [sha256.Size]byte, state persistentGroupState) {
	store.stateMu.Lock()
	store.validated[groupID] = validatedGroupState{fingerprint: fingerprint, state: state}
	store.stateMu.Unlock()
}

// compactPersistentGroupState keeps the current published LKG and a bounded
// recent recovery window. Older decisions retain their checksummed identity
// and sequence but not another full copy of the route bundle.
func compactPersistentGroupState(state *persistentGroupState) {
	if state == nil || len(state.Ledger) == 0 {
		return
	}
	keep := make(map[uint64]struct{}, retainedGroupCandidateBundles+1)
	if state.Published != nil && state.Published.CandidateLedgerSequence > 0 {
		keep[state.Published.CandidateLedgerSequence] = struct{}{}
	}
	if state.Candidate != nil && state.Candidate.CandidateLedgerSequence > 0 {
		keep[state.Candidate.CandidateLedgerSequence] = struct{}{}
	}
	for index := range state.CandidateHistory {
		if state.CandidateHistory[index].CandidateLedgerSequence > 0 {
			keep[state.CandidateHistory[index].CandidateLedgerSequence] = struct{}{}
		}
	}
	remaining := retainedGroupCandidateBundles
	for index := len(state.Ledger) - 1; index >= 0 && remaining > 0; index-- {
		entry := state.Ledger[index]
		if entry.Status != GroupShadowStatusCompiled || entry.Bundle == nil {
			continue
		}
		keep[entry.Sequence] = struct{}{}
		remaining--
	}
	for index := range state.Ledger {
		entry := &state.Ledger[index]
		if entry.Status != GroupShadowStatusCompiled || entry.Bundle == nil {
			continue
		}
		if _, retained := keep[entry.Sequence]; retained {
			entry.BundleArchived = false
			continue
		}
		entry.Bundle = nil
		entry.BundleArchived = true
	}
}

// compactPersistentGroupStateForSize preserves the serving and newest
// candidates while shrinking older recovery copies before the hard durable
// state limit can reject a write.
func compactPersistentGroupStateForSize(state *persistentGroupState) error {
	return compactPersistentGroupStateForLimit(state, maxPersistentGroupStateBytes)
}

type countingWriter int

func (c *countingWriter) Write(p []byte) (int, error) {
	*c += countingWriter(len(p))
	return len(p), nil
}

func persistentGroupStateMandatorySequences(state *persistentGroupState) map[uint64]struct{} {
	mandatory := make(map[uint64]struct{}, 3+len(state.CandidateHistory))
	if state.Published != nil && state.Published.CandidateLedgerSequence > 0 {
		mandatory[state.Published.CandidateLedgerSequence] = struct{}{}
	}
	if state.Candidate != nil && state.Candidate.CandidateLedgerSequence > 0 {
		mandatory[state.Candidate.CandidateLedgerSequence] = struct{}{}
	}
	for index := range state.CandidateHistory {
		if state.CandidateHistory[index].CandidateLedgerSequence > 0 {
			mandatory[state.CandidateHistory[index].CandidateLedgerSequence] = struct{}{}
		}
	}
	for index := len(state.Ledger) - 1; index >= 0; index-- {
		entry := state.Ledger[index]
		if entry.Status == GroupShadowStatusCompiled && entry.Bundle != nil {
			mandatory[entry.Sequence] = struct{}{}
			break
		}
	}
	return mandatory
}

func hasCompactablePersistentBundles(state *persistentGroupState) bool {
	if len(state.CandidateHistory) > 0 {
		return true
	}
	mandatory := persistentGroupStateMandatorySequences(state)
	for index := range state.Ledger {
		entry := &state.Ledger[index]
		if entry.Status == GroupShadowStatusCompiled && entry.Bundle != nil {
			if _, retained := mandatory[entry.Sequence]; !retained {
				return true
			}
		}
	}
	return false
}

func persistentJSONSize(value any) (int, error) {
	var counter countingWriter
	if err := json.NewEncoder(&counter).Encode(value); err != nil {
		return 0, fmt.Errorf("encode edge-control group state for compaction: %w", err)
	}
	return int(counter) - 1, nil // Encoder appends a newline.
}

func compactPersistentGroupStateForLimit(state *persistentGroupState, limit int) error {
	if state == nil {
		return nil
	}
	copy := *state
	copy.Digest = persistentGroupStateDigestPlaceholder
	size, err := persistentJSONSize(copy)
	target := min(limit, targetPersistentGroupStateBytes)
	if err != nil || size <= target {
		return err
	}
	// The ledger can be much larger than a retained bundle. Account only for
	// changed JSON values. The writer still verifies the final encoded size.
	archive := func(entry *GroupShadowLedgerEntry) error {
		before, err := persistentJSONSize(entry)
		if err != nil {
			return err
		}
		entry.Bundle = nil
		entry.BundleArchived = true
		after, err := persistentJSONSize(entry)
		if err != nil {
			return err
		}
		size -= before - after
		return nil
	}
	for size > target && len(state.CandidateHistory) > 0 {
		removed := state.CandidateHistory[0]
		n, err := persistentJSONSize(removed)
		if err != nil {
			return err
		}
		if len(state.CandidateHistory) == 1 {
			size -= n + len(`,"candidate_history":[]`)
		} else {
			size -= n + 1
		}
		state.CandidateHistory = state.CandidateHistory[1:]
		// Removing the history reference may free its ledger bundle too.
		keep := persistentGroupStateMandatorySequences(state)
		remaining := retainedGroupCandidateBundles
		for i := len(state.Ledger) - 1; i >= 0; i-- {
			e := &state.Ledger[i]
			if e.Status != GroupShadowStatusCompiled || e.Bundle == nil {
				continue
			}
			if remaining > 0 {
				remaining--
				continue
			}
			if _, ok := keep[e.Sequence]; !ok {
				if err := archive(e); err != nil {
					return err
				}
			}
		}
	}
	mandatory := persistentGroupStateMandatorySequences(state)
	for index := range state.Ledger {
		if size <= target {
			break
		}
		entry := &state.Ledger[index]
		if entry.Status != GroupShadowStatusCompiled || entry.Bundle == nil {
			continue
		}
		if _, retained := mandatory[entry.Sequence]; retained {
			continue
		}
		if err := archive(entry); err != nil {
			return err
		}
	}
	if size > limit {
		return errors.New("edge-control group state exceeds durable size limit after compaction")
	}
	return nil
}

// The digest covers the canonical object with an empty final digest.
// Retain only that field (and Encoder's newline) while hashing the prefix
// and sending it straight to the destination, including for compressed files.
const groupStateTrailer = `,"digest":""}` + "\n"

type groupStatePrefix struct {
	dst  io.Writer
	tail []byte
	size int
}

func (w *groupStatePrefix) Write(p []byte) (int, error) {
	n := len(p)
	// Account for the final digest and exclude the encoder's newline
	// before sending an oversized state through the compressor.
	if n > maxDecodedPersistentGroupStateBytes-len(persistentGroupStateDigestPlaceholder)+1-w.size {
		return 0, errors.New("edge-control decoded group state exceeds bound")
	}
	if len(p) < len(groupStateTrailer) {
		// A split trailer can span multiple writes. Only join short fragments.
		p = append(w.tail, p...)
	} else if len(w.tail) > 0 {
		if _, err := w.dst.Write(w.tail); err != nil {
			return 0, err
		}
	}
	split := max(0, len(p)-len(groupStateTrailer))
	if split > 0 {
		if _, err := w.dst.Write(p[:split]); err != nil {
			return 0, err
		}
	}
	w.tail = append(w.tail[:0], p[split:]...)
	w.size += n
	return n, nil
}

func encodePersistentGroupStateWithDigest(state *persistentGroupState, compressed bool) ([]byte, int, error) {
	var buf bytes.Buffer
	var dst io.Writer = &buf
	var zw *gzip.Writer
	if compressed {
		var err error
		zw, err = gzip.NewWriterLevel(&buf, gzip.BestSpeed)
		if err != nil {
			return nil, 0, err
		}
		dst = zw
	}
	hash := sha256.New()
	prefix := groupStatePrefix{dst: io.MultiWriter(hash, dst)}
	wire := *state
	wire.Digest = ""
	if err := json.NewEncoder(&prefix).Encode(wire); err != nil {
		return nil, 0, fmt.Errorf("encode edge-control group state: %w", err)
	}
	if string(prefix.tail) != groupStateTrailer {
		return nil, 0, errors.New("edge-control group state requires a final digest field")
	}
	hash.Write([]byte(strings.TrimSuffix(groupStateTrailer, "\n")))
	digest := "sha256:" + hex.EncodeToString(hash.Sum(nil))
	expandedBytes := prefix.size - 1 + len(digest)
	if _, err := io.WriteString(dst, `,"digest":"`+digest+`"}`); err != nil {
		return nil, 0, err
	}
	if compressed {
		if err := zw.Close(); err != nil {
			return nil, 0, err
		}
	}
	state.Digest = digest
	return buf.Bytes(), expandedBytes, nil
}

func (store *PersistentGroupStore) writeGroupState(path string, state persistentGroupState) error {
	state.Schema = persistentGroupStateSchemaV1
	state.GroupID = normalizeGroupID(state.GroupID)
	// Validate all content bindings before serializing.
	if err := validatePersistentGroupStateContents(state, state.GroupID); err != nil {
		return err
	}
	compressed := store.groupUsesCompression(state.GroupID)
	data, expandedBytes, err := encodePersistentGroupStateWithDigest(&state, compressed)
	if err != nil {
		return err
	}
	if len(data) > maxPersistentGroupStateBytes {
		return errors.New("edge-control group state exceeds durable size limit")
	}
	temporary, err := os.CreateTemp(store.root, ".group-state-*.tmp")
	if err != nil {
		return fmt.Errorf("create edge-control group state temporary file: %w", err)
	}
	temporaryPath := temporary.Name()
	defer func() { _ = os.Remove(temporaryPath) }()
	if err := temporary.Chmod(0o600); err != nil {
		_ = temporary.Close()
		return err
	}
	if _, err := temporary.Write(data); err != nil {
		_ = temporary.Close()
		return err
	}
	if err := temporary.Sync(); err != nil {
		_ = temporary.Close()
		return err
	}
	if err := temporary.Close(); err != nil {
		return err
	}
	if err := os.Rename(temporaryPath, path); err != nil {
		return fmt.Errorf("replace edge-control group state: %w", err)
	}
	directory, err := os.Open(store.root)
	if err != nil {
		return fmt.Errorf("open edge-control state directory for sync: %w", err)
	}
	if err := directory.Sync(); err != nil {
		_ = directory.Close()
		return fmt.Errorf("sync edge-control state directory: %w", err)
	}
	if err := directory.Close(); err != nil {
		return fmt.Errorf("close edge-control state directory: %w", err)
	}
	store.cacheValidatedGroupState(state.GroupID, sha256.Sum256(data), clonePersistentGroupState(state))
	store.reportStorageUsage(state, compressed, len(data), expandedBytes)
	return nil
}

func (store *PersistentGroupStore) groupUsesCompression(groupID string) bool {
	store.stateMu.Lock()
	defer store.stateMu.Unlock()
	return store.compressStateWrites || store.compressedGroups[groupID]
}

func (store *PersistentGroupStore) reportStorageUsage(state persistentGroupState, compressed bool, encodedBytes, expandedBytes int) {
	store.stateMu.Lock()
	defer store.stateMu.Unlock()
	changed := store.compressedGroups[state.GroupID] != compressed
	store.compressedGroups[state.GroupID] = compressed
	if !changed && time.Since(store.storageReports[state.GroupID]) < 5*time.Minute {
		return
	}
	store.storageReports[state.GroupID] = time.Now()
	log.Printf("edge-control group storage group=%s compressed=%t encoded_bytes=%d expanded_bytes=%d encoded_limit=%d expanded_limit=%d shadow_entries=%d authority_entries=%d", state.GroupID, compressed, encodedBytes, expandedBytes, maxPersistentGroupStateBytes, maxDecodedPersistentGroupStateBytes, len(state.Ledger), len(state.AuthorityLedger))
}

func validatePersistentGroupState(state persistentGroupState, groupID string) error {
	if state.Digest != persistentGroupStateDigest(state) {
		return errors.New("edge-control persistent group state identity or digest is invalid")
	}
	return validatePersistentGroupStateContents(state, groupID)
}

func validatePersistentGroupStateContents(state persistentGroupState, groupID string) error {
	groupID = normalizeGroupID(groupID)
	if state.Schema != persistentGroupStateSchemaV1 || normalizeGroupID(state.GroupID) != groupID || state.Revision == 0 {
		return errors.New("edge-control persistent group state identity or digest is invalid")
	}
	if err := validateGroupCompileInputs(state); err != nil {
		return err
	}
	if err := validateGroupPublicationOriginals(state); err != nil {
		return err
	}
	if err := validateGroupPendingRoots(state); err != nil {
		return err
	}
	if state.Inventory != nil {
		if state.Inventory.Schema != GroupInventorySchemaV1 || normalizeGroupID(state.Inventory.GroupID) != groupID || state.Inventory.Sequence == 0 || strings.TrimSpace(state.Inventory.Generation) == "" {
			return errors.New("edge-control persistent group inventory is invalid")
		}
	}
	if state.InventoryProducer != nil {
		if err := validateGroupInventoryProducerState(*state.InventoryProducer, groupID); err != nil {
			return err
		}
		if state.Inventory == nil || state.Inventory.ObservedAt.IsZero() ||
			state.Inventory.Generation != groupInventoryProducerGeneration(state.InventoryProducer.Generation, *state.Inventory) {
			return errors.New("edge-control persistent inventory is not bound to its producer cursor")
		}
	}
	for index, persisted := range state.Ledger {
		if persisted.BundleArchived {
			if persisted.Schema != GroupShadowLedgerSchemaV1 || normalizeGroupID(persisted.GroupID) != groupID ||
				persisted.Sequence != uint64(index+1) || persisted.Status != GroupShadowStatusCompiled || persisted.Bundle != nil ||
				persisted.Authority != "none" || persisted.PublicationEnabled || strings.TrimSpace(persisted.RouteIntentGeneration) == "" ||
				!strings.HasPrefix(persisted.InputDigest, "sha256:") || len(persisted.InputDigest) != len("sha256:")+sha256.Size*2 ||
				persisted.RecordedAt.IsZero() || persisted.BundleGeneration == "" || persisted.FailureCode != "" ||
				persisted.LastSuccessfulBundleGeneration != persisted.BundleGeneration {
				return errors.New("edge-control archived group candidate is invalid")
			}
			continue
		}
		candidate := cloneGroupShadowLedgerEntry(persisted)
		if candidate.Sequence != uint64(index+1) {
			return errors.New("edge-control persistent group ledger sequence is invalid")
		}
		candidate.Sequence = 0
		appended, err := prepareGroupShadowLedgerAppend(groupID, uint64(index), state.Ledger[:index], candidate)
		if err != nil || appended.Sequence != persisted.Sequence {
			return errors.New("edge-control persistent group ledger transition is invalid")
		}
	}
	lastPublishedGeneration := ""
	lastPublishedSequence := uint64(0)
	lastPublishedDigest := ""
	lastPublishedCandidate := uint64(0)
	lastRecoveryEpoch := uint64(0)
	for index, entry := range state.AuthorityLedger {
		if entry.Schema != GroupAuthorityLedgerSchemaV1 || normalizeGroupID(entry.GroupID) != groupID || entry.Sequence != uint64(index+1) ||
			entry.Authority != "edge-control" || !entry.PublicationEnabled || entry.RecordedAt.IsZero() ||
			strings.TrimSpace(entry.RouteIntentGeneration) == "" || entry.RouteIntentGeneration != strings.TrimSpace(entry.RouteIntentGeneration) ||
			(entry.Status != GroupAuthorityStatusPublished && entry.Status != GroupAuthorityStatusFailed) {
			return errors.New("edge-control persistent group authority ledger is invalid")
		}
		if entry.CandidateLedgerSequence > uint64(len(state.Ledger)) {
			return errors.New("edge-control persistent group authority candidate sequence is invalid")
		}
		if entry.RecoveryEpoch == 0 {
			if entry.RecoveryReason != "" {
				return errors.New("edge-control persistent group recovery reason has no epoch")
			}
		} else {
			if entry.Status != GroupAuthorityStatusPublished || entry.RecoveryEpoch != lastRecoveryEpoch+1 || strings.TrimSpace(entry.RecoveryReason) == "" || len(entry.RecoveryReason) > 256 {
				return errors.New("edge-control persistent group recovery epoch is invalid")
			}
			lastRecoveryEpoch = entry.RecoveryEpoch
		}
		if entry.Status == GroupAuthorityStatusPublished {
			if entry.CandidateLedgerSequence == 0 || entry.BundleGeneration == "" || entry.LastPublishedBundleGeneration != entry.BundleGeneration ||
				!groupAuthorityDigestPattern.MatchString(entry.PublishedBundleDigest) || !groupAuthorityKeyIDPattern.MatchString(entry.SigningKeyID) || entry.FailureCode != "" {
				return errors.New("edge-control persistent group published authority entry is invalid")
			}
			candidate := state.Ledger[entry.CandidateLedgerSequence-1]
			if candidate.Status != GroupShadowStatusCompiled || candidate.BundleGeneration != entry.BundleGeneration ||
				(candidate.Bundle == nil && !candidate.BundleArchived) || (candidate.Bundle != nil && candidate.Bundle.Generation != entry.BundleGeneration) {
				return errors.New("edge-control persistent group authority entry lost candidate binding")
			}
			lastPublishedGeneration = entry.BundleGeneration
			lastPublishedSequence = entry.Sequence
			lastPublishedDigest = entry.PublishedBundleDigest
			lastPublishedCandidate = entry.CandidateLedgerSequence
		} else if entry.FailureCode == "" || entry.BundleGeneration != "" || entry.PublishedBundleDigest != "" || entry.SigningKeyID != "" ||
			entry.LastPublishedBundleGeneration != lastPublishedGeneration {
			return errors.New("edge-control persistent group failed authority entry changed LKG")
		}
	}
	if state.Published == nil {
		if lastPublishedGeneration != "" {
			return errors.New("edge-control persistent group published head is missing")
		}
	} else {
		if err := validateGroupPublishedBundle(groupID, *state.Published); err != nil {
			return err
		}
		candidateMatchesPublished := false
		if lastPublishedCandidate > 0 && lastPublishedCandidate <= uint64(len(state.Ledger)) {
			candidate := state.Ledger[lastPublishedCandidate-1]
			switch {
			case candidate.Bundle != nil && !candidate.BundleArchived:
				candidateMatchesPublished = groupAuthorityCandidateDigest(*candidate.Bundle) == groupAuthorityCandidateDigest(state.Published.Bundle)
			case candidate.Bundle == nil && candidate.BundleArchived:
				// Compaction may archive the shadow payload after publication. The
				// published bundle is the durable recovery source; retain the
				// binding through its immutable generation instead of rejecting the
				// whole group state as corrupt.
				candidateMatchesPublished = candidate.BundleGeneration == state.Published.Bundle.Generation &&
					candidate.LastSuccessfulBundleGeneration == state.Published.Bundle.Generation
			}
		}
		if state.Published.PublicationSequence != lastPublishedSequence || state.Published.CandidateLedgerSequence != lastPublishedCandidate ||
			state.Published.Bundle.Generation != lastPublishedGeneration || state.Published.Digest != lastPublishedDigest || state.Published.RecoveryEpoch != lastRecoveryEpoch ||
			!candidateMatchesPublished {
			return errors.New("edge-control persistent group published head does not match authority ledger")
		}
	}
	if state.Candidate != nil {
		if err := validatePersistentCandidateBinding(state, groupID, *state.Candidate); err != nil {
			return err
		}
	}
	if len(state.CandidateHistory) > retainedGroupCandidateBundles {
		return errors.New("edge-control persistent candidate history exceeds its retention bound")
	}
	previousEpoch := uint64(0)
	for index := range state.CandidateHistory {
		candidate := state.CandidateHistory[index]
		if candidate.Epoch <= previousEpoch || (state.Candidate != nil && candidate.Epoch >= state.Candidate.Epoch) {
			return errors.New("edge-control persistent candidate history order is invalid")
		}
		if err := validatePersistentCandidateBinding(state, groupID, candidate); err != nil {
			return err
		}
		previousEpoch = candidate.Epoch
	}
	return nil
}

func validatePersistentCandidateBinding(state persistentGroupState, groupID string, candidate GroupCandidateBundle) error {
	if err := validateGroupCandidateBundle(groupID, candidate); err != nil {
		return err
	}
	if candidate.CandidateLedgerSequence == 0 || candidate.CandidateLedgerSequence > uint64(len(state.Ledger)) ||
		state.Ledger[candidate.CandidateLedgerSequence-1].Bundle == nil || state.Ledger[candidate.CandidateLedgerSequence-1].BundleArchived ||
		state.Ledger[candidate.CandidateLedgerSequence-1].RouteIntentGeneration != candidate.RouteIntentGeneration ||
		state.Ledger[candidate.CandidateLedgerSequence-1].InventoryGeneration != candidate.InventoryGeneration ||
		state.Ledger[candidate.CandidateLedgerSequence-1].InventoryDigest != candidate.Record.InventoryDigest ||
		(state.Ledger[candidate.CandidateLedgerSequence-1].ActiveSlot != "a" && state.Ledger[candidate.CandidateLedgerSequence-1].ActiveSlot != "b") ||
		groupAuthorityCandidateDigest(*state.Ledger[candidate.CandidateLedgerSequence-1].Bundle) != groupAuthorityCandidateDigest(candidate.Bundle) {
		return errors.New("edge-control persistent candidate is not bound to the group shadow ledger")
	}
	if candidate.ServingAuthority != nil {
		if state.Published == nil || state.Published.CandidateLedgerSequence != candidate.CandidateLedgerSequence ||
			candidate.ServingAuthority.WorkerSlot != candidate.CurrentWorkerSlot ||
			(!servingAuthorityMatchesCurrentPublication(candidate.ServingAuthority.BundleVersion, *state.Published) &&
				!servingAuthorityCanUsePublicationRefresh(candidate.ServingAuthority.BundleVersion, state.Published.Bundle.Generation,
					state.Published.PublicationSequence, state.Published.RecoveryEpoch, candidate.CurrentWorkerSlot)) {
			return errors.New("edge-control persistent candidate lost its serving authority witness")
		}
	}
	return nil
}

func persistentGroupStateDigest(state persistentGroupState) string {
	state.Digest = ""
	payload, err := json.Marshal(state)
	if err != nil {
		panic(fmt.Sprintf("encode edge-control persistent group digest: %v", err))
	}
	digest := sha256.Sum256(payload)
	return "sha256:" + hex.EncodeToString(digest[:])
}

func clonePersistentGroupState(state persistentGroupState) persistentGroupState {
	if state.PublicationOriginals != nil {
		originals := make([]GroupPublishedBundle, len(state.PublicationOriginals))
		for i := range originals {
			originals[i] = cloneGroupPublishedBundle(state.PublicationOriginals[i])
		}
		state.PublicationOriginals = originals
	}
	if state.PendingRootRecords != nil {
		state.PendingRootRecords = append([]GroupPendingRootRecord(nil), state.PendingRootRecords...)
	}
	if state.RetentionInputs != nil {
		inputs := make([]GroupCompileInput, len(state.RetentionInputs))
		for i := range inputs {
			inputs[i] = cloneGroupCompileInput(state.RetentionInputs[i])
		}
		state.RetentionInputs = inputs
	}
	if state.Inventory != nil {
		inventory := cloneGroupInventorySnapshot(*state.Inventory)
		state.Inventory = &inventory
	}
	if state.InventoryProducer != nil {
		producer := cloneGroupInventoryProducerState(*state.InventoryProducer)
		state.InventoryProducer = &producer
	}
	if state.Ledger != nil {
		state.Ledger = append([]GroupShadowLedgerEntry(nil), state.Ledger...)
		for index := range state.Ledger {
			if state.Ledger[index].Bundle != nil {
				bundle := cloneEdgeRouteBundle(*state.Ledger[index].Bundle)
				state.Ledger[index].Bundle = &bundle
			}
		}
	}
	state.AuthorityLedger = append([]GroupAuthorityLedgerEntry(nil), state.AuthorityLedger...)
	if state.Published != nil {
		published := cloneGroupPublishedBundle(*state.Published)
		state.Published = &published
	}
	if state.Candidate != nil {
		candidate := cloneGroupCandidateBundle(*state.Candidate)
		state.Candidate = &candidate
	}
	if len(state.CandidateHistory) > 0 {
		history := make([]GroupCandidateBundle, len(state.CandidateHistory))
		for index := range state.CandidateHistory {
			history[index] = cloneGroupCandidateBundle(state.CandidateHistory[index])
		}
		state.CandidateHistory = history
	}
	return state
}

func cloneGroupInventorySnapshot(snapshot GroupInventorySnapshot) GroupInventorySnapshot {
	snapshot.Instances = append([]GroupInstance(nil), snapshot.Instances...)
	for i := range snapshot.Instances {
		snapshot.Instances[i] = cloneInventoryInstance(snapshot.Instances[i])
	}
	if snapshot.verifiedProducer != nil {
		producer := cloneGroupInventoryProducerState(*snapshot.verifiedProducer)
		snapshot.verifiedProducer = &producer
	}
	return snapshot
}

func cloneInventoryInstance(instance GroupInstance) GroupInstance {
	instance.BootstrapEligibility = cloneBootstrapEligibility(instance.BootstrapEligibility)
	if instance.ServingHealthy != nil {
		value := *instance.ServingHealthy
		instance.ServingHealthy = &value
	}
	return instance
}
