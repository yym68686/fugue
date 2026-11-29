package main

import (
	"testing"

	"fugue/internal/productioncontrol"
)

func TestCompareTLSIssuerLegacyOwner(t *testing.T) {
	when := int64(12345)
	api := productioncontrol.TLSIssuerObservation{Owner: "api", PolicyGeneration: 2}
	worker := productioncontrol.TLSIssuerObservation{Owner: "worker", PolicyGeneration: 3, TransferUnix: &when, Fenced: true}
	for _, test := range []struct {
		name string
		got  productioncontrol.TLSIssuerObservation
		raw  string
		ok   bool
	}{
		{"api", api, `{"owner":"api","policyGeneration":2,"transferUnix":null,"fenced":false}`, true},
		{"worker", worker, `{"owner":"worker","policyGeneration":3,"transferUnix":12345,"fenced":true}`, true},
		{"missing null", api, `{"owner":"api","policyGeneration":2,"fenced":false}`, false},
		{"wrong version", worker, `{"owner":"worker","policyGeneration":2,"transferUnix":12345,"fenced":true}`, false},
		{"wrong checkpoint", worker, `{"owner":"worker","policyGeneration":3,"transferUnix":12344,"fenced":true}`, false},
		{"wrong fence", worker, `{"owner":"worker","policyGeneration":3,"transferUnix":12345,"fenced":false}`, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := compareTLSIssuerLegacyOwner(test.got, []byte(test.raw)); (err == nil) != test.ok {
				t.Fatalf("unexpected comparison result: %v", err)
			}
		})
	}
}
