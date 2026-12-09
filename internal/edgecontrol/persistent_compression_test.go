package edgecontrol

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fugue/internal/testkit"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestPersistentCompressionPreservesAuthorityAndRollbackReader(t *testing.T) {
	groupID := "edge-group-country-us"
	store, _, _, _ := groupPromotionFixture(t, groupID, time.Date(2026, 10, 14, 0, 0, 0, 0, time.UTC))
	path := store.groupStatePath(groupID)
	before, err := store.readGroupState(path, groupID)
	mustNoErr(t, err)
	plain, _ := os.ReadFile(path)
	testkit.Require(t, bytes.HasPrefix(plain, []byte("{")), "read-compatible release enabled compression without configuration")
	store.compressStateWrites = true
	mustNoErr(t, store.writeGroupState(path, before))
	compressed, _ := os.ReadFile(path)
	testkit.Require(t, !(!bytes.HasPrefix(compressed, []byte{0x1f, 0x8b}) || len(compressed) >= len(plain)), "compressed format was not written")
	rollback, err := OpenPersistentGroupStore(store.root)
	mustNoErr(t, err)
	after, err := rollback.readGroupState(path, groupID)
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(before, after)), "reader changed authority, ledger, candidate or checksum", err)
	mustNoErr(t, rollback.writeGroupState(path, after))
	continued, _ := os.ReadFile(path)
	testkit.Require(t, bytes.HasPrefix(continued, []byte{0x1f, 0x8b}), "rollback silently reverted a committed compressed format")
	for name, corrupt := range map[string][]byte{
		"truncated":    compressed[:len(compressed)-8],
		"trailing":     append(append([]byte(nil), compressed...), 'x'),
		"concatenated": append(append([]byte(nil), compressed...), compressed...),
	} {
		t.Run(name, func(t *testing.T) {
			mustNoErr(t, os.WriteFile(path, corrupt, 0o600))
			if _, err := rollback.readGroupState(path, groupID); err == nil {
				t.Fatal("invalid compressed state was accepted")
			}
		})
	}
	var tampered bytes.Buffer
	writer := gzip.NewWriter(&tampered)
	changed := before
	changed.Revision++
	raw, _ := json.Marshal(changed)
	_, _ = writer.Write(raw)
	_ = writer.Close()
	_ = os.WriteFile(path, tampered.Bytes(), 0o600)
	if _, err := rollback.readGroupState(path, groupID); err == nil {
		t.Fatal("compressed state bypassed checksum authentication")
	}
}

func TestPersistentCompressionRetainsMetadataBeyondLegacyCeiling(t *testing.T) {
	groupID := "edge-group-country-us"
	state := persistentGroupState{Schema: persistentGroupStateSchemaV1, GroupID: groupID, Revision: 1}
	for index := 0; index < 60000; index++ {
		state.Ledger = append(state.Ledger, GroupShadowLedgerEntry{
			Schema: GroupShadowLedgerSchemaV1, GroupID: groupID, Sequence: uint64(index + 1),
			Status: GroupShadowStatusCompiled, BundleArchived: true, Authority: "none",
			RouteIntentGeneration: strings.Repeat("generation", 140),
			InputDigest:           "sha256:" + strings.Repeat("a", 64), BundleGeneration: "retained-generation",
			LastSuccessfulBundleGeneration: "retained-generation", RecordedAt: time.Date(2026, 10, 14, 0, 0, index, 0, time.UTC),
		})
	}
	if err := compactPersistentGroupStateForSize(&state); err == nil {
		t.Fatal("fixture did not reproduce metadata-only durable ceiling")
	}
	mustNoErr(t, compactPersistentGroupStateForLimit(&state, maxDecodedPersistentGroupStateBytes))
	store, err := OpenPersistentGroupStoreWithOptions(privateStateDir(t), PersistentGroupStoreOptions{CompressStateWrites: true})
	mustNoErr(t, err)
	path := store.groupStatePath(groupID)
	mustNoErr(t, store.writeGroupState(path, state))
	reopened, _ := OpenPersistentGroupStore(store.root)
	after, err := reopened.readGroupState(path, groupID)
	testkit.Require(t, !(err != nil || len(after.Ledger) != len(state.Ledger) || !reflect.DeepEqual(after.Ledger, state.Ledger)), "compressed continuation lost ledger evidence", err)
}

func TestPersistentCompressionPrivateSnapshotReplay(t *testing.T) {
	snapshotPath := os.Getenv("FUGUE_STORAGE_REPLAY_SNAPSHOT")
	if snapshotPath == "" {
		t.Skip("private read-only authority snapshot not supplied")
	}
	groupID := "edge-group-country-us"
	store, err := OpenPersistentGroupStoreWithOptions(privateStateDir(t), PersistentGroupStoreOptions{CompressStateWrites: true})
	mustNoErr(t, err)
	raw, err := os.ReadFile(snapshotPath)
	mustNoErr(t, err)
	path := store.groupStatePath(groupID)
	mustNoErr(t, os.WriteFile(path, raw, 0o600))
	before, err := store.readGroupState(path, groupID)
	mustNoErr(t, err)
	mustNoErr(t, store.writeGroupState(path, before))
	rollback, _ := OpenPersistentGroupStore(store.root)
	after, err := rollback.readGroupState(path, groupID)
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(before, after)), "private snapshot changed through compression", err)
	t.Logf("validated shadow_entries=%d authority_entries=%d revision=%d", len(after.Ledger), len(after.AuthorityLedger), after.Revision)
}
