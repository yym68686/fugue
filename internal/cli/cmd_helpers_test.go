package cli

import (
	"bytes"
	"io"
	"testing"
)

func TestKeyValueOutputRejectsIncompletePairsBeforeWriting(t *testing.T) {
	var output bytes.Buffer
	if err := writeKVs(&output, "stage", "pending", "reason"); err == nil {
		t.Fatal("missing value was silently dropped")
	}
	if output.Len() != 0 {
		t.Fatalf("incomplete output was emitted: %q", output.String())
	}
	writer := errWriter{w: &output, err: io.ErrClosedPipe}
	writer.KVs("reason")
	if writer.err != io.ErrClosedPipe {
		t.Fatalf("first output error was overwritten: %v", writer.err)
	}
}

func TestKeyValueOutputPreservesOrderAndEmptyValues(t *testing.T) {
	var output bytes.Buffer
	if err := writeKVs(&output, "stage", "pending", "reason", ""); err != nil {
		t.Fatal(err)
	}
	if got := output.String(); got != "stage=pending\nreason=\n" {
		t.Fatalf("unexpected output: %q", got)
	}
}
