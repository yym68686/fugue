package dnsserver

import (
	"crypto/sha256"
	"encoding/json"
	"fugue/internal/testkit"
	"testing"
	"time"
)

func TestDNSCheckpointReuseChecksActualFileAndCurrentTrust(t *testing.T) {
	s, parent, candidate := sharedDNSPayloadFixture(t, 0)
	record := dnsServingCheckpoint{Schema: "fugue.dns.positive-checkpoint/v1", NodeID: s.Config.DNSNodeID, GroupID: s.Config.EdgeGroupID, Parent: parent, Candidate: candidate, AppliedAt: time.Now().UTC(), Positive: true}
	mustNoErr(t, s.signDNSCheckpoint(&record))
	raw, err := json.Marshal(record)
	mustNoErr(t, err)
	s.platformCheckpoint.Store(&dnsPersistedCheckpoint{sha256.Sum256(raw), record})
	testkit.Require(t, s.validPreviousDNSCheckpoint(raw), "valid materialized checkpoint rejected")
	testkit.Require(t, !s.validPreviousDNSCheckpoint(append(append([]byte{}, raw...), 'x')), "corrupt replacement accepted")
	s.Config.BundleRevokedKeyIDs = []string{s.Config.BundleSigningKeyID}
	testkit.Require(t, !s.validPreviousDNSCheckpoint(raw), "cache hid key revocation")
	s.Config.BundleRevokedKeyIDs = nil
	record.Candidate.Artifact.Content["unexpected"] = true
	testkit.Require(t, s.validPreviousDNSCheckpoint(raw), "mutated memory prevented valid file recovery")
	testkit.Require(t, !s.validPreviousDNSCheckpoint([]byte(`{}`)), "arbitrary file borrowed cached authority")
}
