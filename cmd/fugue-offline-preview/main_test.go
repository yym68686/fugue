package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestPreviewRequiresOneBoundedTypedSnapshot(t *testing.T) {
	for _, tc := range []struct{ name, input string }{
		{"missing inventory", `{}`},
		{"second snapshot", `{"holds":[]} {}`},
		{"unknown field", `{"holds":[],"approve":true}`},
		{"oversized", `{"holds":[]}` + strings.Repeat(" ", 2<<20)},
		{"missing observation time", `{"holds":[],"observations":[{"edge_id":"edge-a"}]}`},
		{"ambiguous observations", `{"holds":[],"captured_at":"2026-01-01T00:00:00Z","observations":[{"edge_id":"edge-a"},{"edge_id":"edge-a"}]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			if err := preview(strings.NewReader(tc.input), &out); err == nil {
				t.Fatal("accepted invalid preview")
			}
			if out.Len() != 0 {
				t.Fatal("emitted a partial decision before rejecting the snapshot")
			}
		})
	}
}

func TestEmptyPreviewDoesNotRequireClock(t *testing.T) {
	var out bytes.Buffer
	if err := preview(strings.NewReader(`{"holds":[]}`), &out); err != nil {
		t.Fatal(err)
	}
	if out.String() != "[]\n" {
		t.Fatalf("expected no recovery decisions, got %q", out.String())
	}
}
