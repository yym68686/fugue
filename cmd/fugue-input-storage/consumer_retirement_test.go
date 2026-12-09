package main

import (
	"fugue/internal/testkit"
	"strings"
	"testing"
)

func TestConsumerRetirementContractDecoderIsStrictAndBounded(t *testing.T) {
	good := `{"version":1,"actor":"neutral-operator","reason":"explicit retirement","permanently_abandon_recovery":true,"targets":[{"consumer_id":"edge-worker:neutral","artifact_kind":"edge_route_bundle","scope_key":"global"}]}`
	testkit.NoErr(t, testkit.Err(decodeConsumerRetirementContract(strings.NewReader(good))))
	for _, raw := range []string{good + `{}`, strings.Replace(good, `"version":1`, `"version":1,"force":true`, 1), strings.Replace(good, `:true`, `:false`, 1), strings.Repeat(" ", 65537) + good} {
		testkit.WantErr(t, testkit.Err(decodeConsumerRetirementContract(strings.NewReader(raw))), "invalid retirement contract accepted")
	}
}
