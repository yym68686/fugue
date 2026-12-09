package edgecontrol

import (
	"bytes"
	"encoding/base64"
	"fugue/internal/testkit"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestGroupCompileInputAttestationNativeCASAndCurrentTrust(t *testing.T) {
	s, _, group, keyDir, _ := publicationInputFixture(t, true)
	path := s.groupStatePath(group)
	state, err := s.readGroupState(path, group)
	testkit.Require(t, !(err != nil || !state.CompileInputAttestationsRequired), "native CAS omitted durable attestation requirement", err)
	keys, err := loadGroupBundleSigningKeyring(filepath.Join(keyDir, group+".json"), group)
	mustNoErr(t, err)
	input := state.RetentionInputs[0]
	testkit.Require(t, !(input.Attestation == nil || !verifyGroupCompileInputAttestation(input, keys) || input.Attestation.InputDigest == digestJSON(input)), "original input was not independently authenticated")
	// Revocation must block admission without making protected history unreadable.
	reopened, err := OpenPersistentGroupStore(s.root)
	mustNoErr(t, err)
	read, err := reopened.readGroupState(path, group)
	testkit.Require(t, !(err != nil || !sameGroupCompileValue(read.RetentionInputs[0], input)), "restart changed protected original", err)
	rotated := groupBundleSigningKey{GroupID: group, generation: 8,
		PrimaryKeyID: "next-key", PrimaryKey: base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{0x55}, 32)),
		PreviousKeyID: keys.PrimaryKeyID, PreviousKey: keys.PrimaryKey}
	testkit.Require(t, verifyGroupCompileInputAttestation(input, rotated), "still trusted original key lost after rotation")
	rotated.RevokedKeyIDs = []string{keys.PrimaryKeyID}
	testkit.Require(t, !verifyGroupCompileInputAttestation(input, rotated), "revoked original input key remained trusted")
	for _, mode := range []string{"missing", "group", "sequence", "time", "revision", "key", "signature", "future-policy"} {
		t.Run(mode, func(t *testing.T) {
			bad := cloneGroupCompileInput(input)
			policy := keys
			switch mode {
			case "missing":
				bad.Attestation = nil
			case "group":
				bad.Attestation.GroupID = "other-group"
			case "sequence":
				bad.Attestation.Sequence++
			case "time":
				bad.Attestation.CapturedAt = bad.Attestation.CapturedAt.Add(time.Nanosecond)
			case "revision":
				bad.Attestation.KeyringRevision++
			case "key":
				bad.Attestation.KeyID = "other-key"
			case "signature":
				bad.Attestation.Signature = base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{0}, 32))
			case "future-policy":
				policy.generation--
			}
			testkit.Require(t, !verifyGroupCompileInputAttestation(bad, policy), "changed original authenticated", mode)
		})
	}
}

func TestGroupCompileInputAttestationRejectsRechecksummedSemanticEquivalent(t *testing.T) {
	s, _, group, keyDir, _ := publicationInputFixture(t, true)
	path := s.groupStatePath(group)
	state, _ := s.readGroupState(path, group)
	bad := cloneGroupCompileInput(state.RetentionInputs[0])
	bad.Inventory.ObservedAt = bad.Inventory.ObservedAt.Add(-time.Nanosecond)
	unsigned := cloneGroupCompileInput(bad)
	unsigned.Attestation = nil
	testkit.Require(t, validateGroupCompileInput(unsigned, group) == nil, "fixture must retain native semantic compilation and freshness")
	// Recompute ordinary checksums, but not the original HMAC.
	bad.Attestation.InputDigest = groupCompileInputSourceDigest(bad)
	testkit.Require(t, validateGroupCompileInput(bad, group) == nil, "fixture must pass structural replay checks")
	state.RetentionInputs[0] = bad
	mustNoErr(t, s.writeGroupState(path, state))
	out, err := ExportGroupOriginalEvidence(t.Context(), path, group, keyDir, []string{state.Published.Bundle.Generation})
	testkit.Require(t, !(err != nil || len(out.Generations[0].CompileInputs) != 1 || len(out.Generations[0].PublicationBindings) != 0 || out.AdmissionAuthenticated), "rechecksummed original acquired signed publication provenance", err)
}

func TestGroupCompileInputAttestationLegacyPrefixNeverBackfilled(t *testing.T) {
	s, group, now, intent := compileInputFixture(t, true)
	compileInputRun(t, s, group, now, intent)
	path := s.groupStatePath(group)
	state, _ := s.readGroupState(path, group)
	state.RetentionInputs[0].Attestation = nil
	state.CompileInputAttestationsRequired = false
	mustNoErr(t, s.writeGroupState(path, state))
	legacy := cloneGroupCompileInput(state.RetentionInputs[0])
	reopened, err := OpenPersistentGroupStoreWithOptions(s.root, PersistentGroupStoreOptions{CompileInputKeyringDir: s.compileInputKeyringDir})
	mustNoErr(t, err)
	compileInputRun(t, reopened, group, now, intent)
	intent.Generation = "next-native-source"
	compileInputRun(t, reopened, group, now, intent)
	state, err = reopened.readGroupState(path, group)
	testkit.Require(t, !(err != nil || len(state.RetentionInputs) != 2 || !sameGroupCompileValue(state.RetentionInputs[0], legacy) || state.RetentionInputs[1].Attestation == nil || !state.CompileInputAttestationsRequired), "upgrade backfilled history or omitted new source", err)
	for _, mode := range []string{"remove-required", "remove-later-seal", "seal-gap"} {
		bad := clonePersistentGroupState(state)
		switch mode {
		case "remove-required":
			bad.CompileInputAttestationsRequired = false
		case "remove-later-seal":
			bad.RetentionInputs[1].Attestation = nil
		case "seal-gap":
			bad.RetentionInputs[0].Attestation = bad.RetentionInputs[1].Attestation
		}
		bad.Digest = persistentGroupStateDigest(bad)
		testkit.Require(t, validatePersistentGroupState(bad, group) != nil, "durable seal requirement bypassed", mode)
	}
}

func TestGroupCompileInputAttestationMissingPolicyRefusesWholeCAS(t *testing.T) {
	if _, err := OpenPersistentGroupStoreWithOptions(privateStateDir(t), PersistentGroupStoreOptions{RetainCompileInputs: true}); err == nil {
		t.Fatal("capture enabled without trusted policy location")
	}
	s, group, now, intent := compileInputFixture(t, true)
	compileInputRun(t, s, group, now, intent)
	path := s.groupStatePath(group)
	before, _ := os.ReadFile(path)
	// Option false cannot append an unsigned source to a sealed group.
	reopened, err := OpenPersistentGroupStore(s.root)
	mustNoErr(t, err)
	intent.Generation = "new-without-policy"
	if b := compileInputRun(t, reopened, group, now, intent); b.Succeeded != 0 || b.Failed != 1 {
		t.Fatal("missing policy admitted successful generation", b)
	}
	after, _ := os.ReadFile(path)
	testkit.Require(t, bytes.Equal(before, after), "missing policy partially committed CAS")
	mustNoErr(t, os.WriteFile(filepath.Join(s.compileInputKeyringDir, group+".json"), []byte(`{}`), 0o600))
	if b := compileInputRun(t, s, group, now, intent); b.Succeeded != 0 || b.Failed != 1 {
		t.Fatal("invalid policy admitted source", b)
	}
	after, _ = os.ReadFile(path)
	testkit.Require(t, bytes.Equal(before, after), "invalid policy partially committed CAS")
}
