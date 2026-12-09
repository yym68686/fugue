package dnsserver

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"fugue/internal/platformconsumer"
	"fugue/internal/testkit"
	"github.com/miekg/dns"
)

func TestDNSSnapshotFailureRetainsExactReplayThroughJoinedStandbyError(t *testing.T) {
	state, _ := businessUnavailableServingState(t)
	before, _ := json.Marshal(state.zones["example.test"].records)
	err := probeDNSServingSnapshot(state)
	var failure *dnsSnapshotProbeFailure
	testkit.Require(t, !(!errors.As(err, &failure) || !strings.Contains(err.Error(), "name_digest=") || strings.Contains(err.Error(), "example.test") || failure.response.Rcode != dns.RcodeServerFailure), "snapshot failure lost its exact query", err)
	service := &Service{}
	journal := decisionTestJournal(t)
	service.decisionAudit.Store(journal)
	service.recordDNSSnapshotFailure(errors.Join(err, platformconsumer.ErrDNSBackendNotSelected))
	select {
	case pending := <-journal.queue:
		journal.append(pending)
	default:
		t.Fatal("standby reporting rejection hid the candidate failure")
	}
	testkit.Require(t, !(journal.dropped.Load() != 0 || len(*journal.records.Load()) != 1), "failed to retain bounded snapshot evidence")
	receipt := (*journal.records.Load())[0]
	testkit.Require(t, !(receipt.Transport != "snapshot" || receipt.WriteSucceeded || receipt.Publication.Loaded != nil || receipt.Publication.LKG != nil || receipt.Publication.ServingLKG || receipt.Publication.Desired == nil || receipt.Publication.Outcome != "snapshot_probe_failed" || !receipt.ObservedAt.Equal(failure.observedAt)), "local candidate execution misrepresented as public serving evidence", receipt)
	result, replayErr := ReplayDNSDecision(receipt)
	testkit.Require(t, !(replayErr != nil || !result.Matched || result.RCode != dns.RcodeServerFailure || len(result.Records) != 1 || result.Records[0].SelectionResult != "business_no_ready_endpoint"), "candidate failure does not replay with its original reason", result, replayErr)
	after, _ := json.Marshal(state.zones["example.test"].records)
	testkit.Require(t, bytes.Equal(before, after), "diagnostics modified candidate policy or facts")
}

func TestDNSSnapshotSuccessDoesNotCreateFailureEvidence(t *testing.T) {
	state, _ := decisionTestState(t)
	mustNoErr(t, probeDNSServingSnapshot(state))
	service := &Service{}
	journal := decisionTestJournal(t)
	service.decisionAudit.Store(journal)
	for _, err := range []error{nil, errors.New("unrelated error"), platformconsumer.ErrDNSBackendNotSelected} {
		service.recordDNSSnapshotFailure(err)
	}
	testkit.Require(t, !(len(journal.queue) != 0 || journal.dropped.Load() != 0), "unrelated outcomes created snapshot evidence")
}
