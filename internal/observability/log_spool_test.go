package observability

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func privateLogSpoolDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "spool")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestLogSpoolAcknowledgesDurableFIFOAndReplaysAfterRestart(t *testing.T) {
	dir := privateLogSpoolDir(t)
	spool, err := openLogSpool(dir, 256)
	if err != nil {
		t.Fatal(err)
	}
	first, second := []byte(`{"line":"first"}`), []byte(`{"line":"second"}`)
	if err := spool.append(first); err != nil {
		t.Fatal(err)
	}
	if err := spool.append(second); err != nil {
		t.Fatal(err)
	}
	if _, err := openLogSpool(dir, 256); err == nil {
		t.Fatal("a second process acquired the single-writer spool")
	}
	if err := spool.close(); err != nil {
		t.Fatal(err)
	}

	spool, err = openLogSpool(dir, 256)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.close()
	receipt, payload, err := spool.head()
	if err != nil || !reflect.DeepEqual(payload, first) {
		t.Fatalf("first durable batch: %q %v", payload, err)
	}
	if err := spool.ack("another-batch.batch"); !errors.Is(err, errLogSpoolReceipt) {
		t.Fatalf("wrong receipt advanced journal: %v", err)
	}
	if err := spool.ack(receipt); err != nil {
		t.Fatal(err)
	}
	receipt, payload, err = spool.head()
	if err != nil || !reflect.DeepEqual(payload, second) {
		t.Fatalf("second durable batch: %q %v", payload, err)
	}
	if err := spool.ack(receipt); err != nil {
		t.Fatal(err)
	}
	if receipt, payload, err := spool.head(); err != nil || receipt != "" || payload != nil || len(spool.batch) != 0 || spool.bytes != 0 {
		t.Fatalf("drained spool still contains data: %q %q %v", receipt, payload, err)
	}
}

func TestLogSpoolFullNeverEvictsAndAcknowledgementReleasesExactCapacity(t *testing.T) {
	dir := privateLogSpoolDir(t)
	payload := []byte(`{"ok":true}`)
	frameSize := int64(len(payload) + logSpoolFrameOverhead)
	spool, err := openLogSpool(dir, 2*frameSize)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.close()
	if err := spool.append(payload); err != nil {
		t.Fatal(err)
	}
	if err := spool.append(payload); err != nil {
		t.Fatal(err)
	}
	if err := spool.append(payload); !errors.Is(err, errLogSpoolFull) {
		t.Fatalf("full spool did not apply backpressure: %v", err)
	}
	head, _, err := spool.head()
	if err != nil {
		t.Fatal(err)
	}
	if err := spool.ack(head); err != nil {
		t.Fatal(err)
	}
	if err := spool.append(payload); err != nil {
		t.Fatalf("acknowledgement did not release bounded storage: %v", err)
	}
	if len(spool.batch) != 2 {
		t.Fatalf("full spool silently evicted data: %d batches", len(spool.batch))
	}
}

func TestLogSpoolKeepsSourceDataForAmbiguousDownstreamAck(t *testing.T) {
	dir := privateLogSpoolDir(t)
	spool, err := openLogSpool(dir, 256)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte(`{"line":"retry after process death"}`)
	if err := spool.append(payload); err != nil {
		t.Fatal(err)
	}
	firstReceipt, firstPayload, err := spool.head()
	if err != nil || firstReceipt == "" || string(firstPayload) != string(payload) {
		t.Fatalf("initial send snapshot: %q %q %v", firstReceipt, firstPayload, err)
	}
	// A crash before ack means the remote write may have succeeded. Reopen
	// retains the same batch and receipt, enabling at-least-once replay.
	if err := spool.close(); err != nil {
		t.Fatal(err)
	}
	spool, err = openLogSpool(dir, 256)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.close()
	secondReceipt, secondPayload, err := spool.head()
	if err != nil || secondReceipt != firstReceipt || string(secondPayload) != string(payload) {
		t.Fatalf("ambiguous downstream result lost batch: %q %q %v", secondReceipt, secondPayload, err)
	}
}

func TestLogSpoolRejectsCorruptCommittedBatchAndNonPrivateDirectory(t *testing.T) {
	dir := privateLogSpoolDir(t)
	spool, err := openLogSpool(dir, 256)
	if err != nil {
		t.Fatal(err)
	}
	if err := spool.append([]byte(`{"line":"protected"}`)); err != nil {
		t.Fatal(err)
	}
	name := spool.batch[0].receipt
	if err := spool.close(); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, name)
	if err := os.WriteFile(file, []byte("truncated"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := openLogSpool(dir, 256); err == nil {
		t.Fatal("corrupt committed data must block startup, not be silently dropped")
	}
}

func TestLogSpoolRemovesUncommittedScratchAndRejectsSequenceGap(t *testing.T) {
	dir := privateLogSpoolDir(t)
	if err := os.WriteFile(filepath.Join(dir, logSpoolScratch), []byte("uncommitted"), 0600); err != nil {
		t.Fatal(err)
	}
	spool, err := openLogSpool(dir, 256)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, logSpoolScratch)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("an uncommitted scratch frame survived recovery", err)
	}
	if err := spool.append([]byte(`{"line":"one"}`)); err != nil {
		t.Fatal(err)
	}
	if err := spool.append([]byte(`{"line":"two"}`)); err != nil {
		t.Fatal(err)
	}
	name := spool.batch[1].receipt
	if err := spool.close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(dir, name), filepath.Join(dir, "00000000000000000004-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.batch")); err != nil {
		t.Fatal(err)
	}
	if _, err := openLogSpool(dir, 256); err == nil {
		t.Fatal("non-contiguous committed journal must fail closed")
	}
}

func TestLogSpoolRejectsInvalidPayloadAndByteBudget(t *testing.T) {
	dir := privateLogSpoolDir(t)
	spool, err := openLogSpool(dir, logSpoolFrameOverhead+4)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.close()
	if err := spool.append([]byte("not JSON")); err == nil {
		t.Fatal("invalid JSON entered the durable queue")
	}
	if err := spool.append([]byte(`{"line":"long"}`)); !errors.Is(err, errLogSpoolFull) {
		t.Fatalf("byte cap was not enforced: %v", err)
	}
	if len(spool.batch) != 0 || spool.bytes != 0 {
		t.Fatal("rejected batch changed the spool frontier")
	}
}

func TestLogSpoolWaitsForAllBackendReceiptsBeforeReleasingBatch(t *testing.T) {
	dir := privateLogSpoolDir(t)
	spool, err := openLogSpool(dir, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.close()
	events := []Event{{Source: "fixture-tenant-1", Kind: EventKindLog, Message: "one"},
		{Source: "fixture-tenant-2", Kind: EventKindLog, Message: "two"}}
	raw, err := json.Marshal(events)
	if err != nil {
		t.Fatal(err)
	}
	if err := spool.append(raw); err != nil {
		t.Fatal(err)
	}
	first, _, err := spool.head()
	if err != nil || first == "" {
		t.Fatal("missing committed batch", err)
	}
	unavailable := errors.New("backend receipt unavailable")
	for _, outcome := range []error{unavailable, nil} {
		sent, err := spool.deliverOne(t.Context(), func(ctx context.Context, got []Event) error {
			if !reflect.DeepEqual(got, events) || ctx.Err() != nil {
				t.Fatalf("drain changed event order or content: %+v", got)
			}
			return outcome
		})
		if sent != (outcome == nil) || !errors.Is(err, outcome) {
			t.Fatalf("unexpected delivery result: %v %v", sent, err)
		}
		if outcome != nil {
			after, _, err := spool.head()
			if err != nil || after != first {
				t.Fatal("failure released an unacknowledged batch", err)
			}
		}
	}
	if got, _, err := spool.head(); got != "" || err != nil {
		t.Fatalf("confirmed batch stayed in spool: %q %v", got, err)
	}
}
