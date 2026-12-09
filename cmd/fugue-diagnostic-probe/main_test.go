package main

import (
	"bytes"
	"encoding/json"
	"testing"

	"fugue/internal/livediagnostics"
	"fugue/internal/testkit"
)

func TestReportTokenWrappingPreservesLargeStructuredEvidence(t *testing.T) {
	rows := make([]map[string]any, 24000)
	for i := range rows {
		rows[i] = map[string]any{"value": json.Number("9007199254740993"), "escaped": "quoted\" slash\\ braces{},[]", "index": i}
	}
	data, _ := json.Marshal(rows)
	r := livediagnostics.ProbeReport{Evidence: []livediagnostics.Evidence{{Name: "sample", Data: data}}}
	var result bytes.Buffer
	testkit.NoErr(t, writeReport(&result, r))
	testkit.Require(t, result.Len() > 1<<20, "fixture does not exercise long reports")
	for _, line := range bytes.Split(result.Bytes(), []byte{'\n'}) {
		testkit.Requiref(t, len(line) <= 33<<10, "report line exceeds bound: %d", len(line))
	}
	var compact bytes.Buffer
	testkit.NoErr(t, json.Compact(&compact, result.Bytes()))
	want, _ := json.Marshal(r)
	testkit.Require(t, bytes.Equal(compact.Bytes(), want), "line wrapping changed report values")
}
