package queryrow

import (
	"encoding/json"
	"fugue/internal/testkit"
	"math"
	"testing"
)

func TestObservabilityScalarsKeepMissingSeparateFromZero(t *testing.T) {
	row := map[string]any{"zero": json.Number("0"), "numeric": " 12.5 ", "invalid": "n/a", "unbounded": math.Inf(1), "nonFinite": math.NaN()}
	for _, key := range []string{"absent", "invalid"} {
		if value, ok := OptionalFloat(row, key); ok || value != 0 {
			t.Fatalf("%s: got value=%v, present=%v", key, value, ok)
		}
	}
	if value, ok := OptionalFloat(row, "zero"); !ok || value != 0 {
		t.Fatalf("explicit zero lost: got value=%v, present=%v", value, ok)
	}
	testkit.Equal(t, Float(row, "numeric"), 12.5, "encoded measurement is")
	for _, key := range []string{"unbounded", "nonFinite"} {
		testkit.Equal(t, FiniteFloat(row, key), 0)
	}
	testkit.Equal(t, String(map[string]any{"id": json.Number("42")}, "id"), "42", "numeric trace attribute rendered as")
}
