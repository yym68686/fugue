package queryrow

import (
	"encoding/json"
	"math"
	"testing"
)

func TestObservabilityScalarsKeepMissingSeparateFromZero(t *testing.T) {
	row := map[string]any{
		"zero":      json.Number("0"),
		"numeric":   " 12.5 ",
		"invalid":   "n/a",
		"unbounded": math.Inf(1),
		"nonFinite": math.NaN(),
	}
	for _, key := range []string{"absent", "invalid"} {
		if value, ok := OptionalFloat(row, key); ok || value != 0 {
			t.Fatalf("%s: got value=%v, present=%v", key, value, ok)
		}
	}
	if value, ok := OptionalFloat(row, "zero"); !ok || value != 0 {
		t.Fatalf("explicit zero lost: got value=%v, present=%v", value, ok)
	}
	if got := Float(row, "numeric"); got != 12.5 {
		t.Fatalf("encoded measurement is %v, want 12.5", got)
	}
	for _, key := range []string{"unbounded", "nonFinite"} {
		if got := FiniteFloat(row, key); got != 0 {
			t.Fatalf("%s reached a finite projection: %v", key, got)
		}
	}
	if got := String(map[string]any{"id": json.Number("42")}, "id"); got != "42" {
		t.Fatalf("numeric trace attribute rendered as %q", got)
	}
}
