package edgehost

import (
	"strings"
	"testing"
)

func TestFleetInputRejectsCommandAndRoleSubstitution(t *testing.T) {
	for _, s := range []string{
		`{"machine":"m","role":"edge","action":"observe","command":"exit"}`,
		`{"machine":"m","role":"edge","action":"apply","release":{"role":"dns","machine":"m"},"withdrawal":{}}`,
		`{"machine":"m","role":"edge","action":"apply","action":"observe"}`,
		`{"machine":"m","role":"dns","action":"check-selected"}`,
		`{"machine":"m","role":"edge","action":"resolve","withdrawal":{}}`,
	} {
		if _, err := DecodeCommand(strings.NewReader(s)); err == nil {
			t.Fatal("unexpected operation admitted", s)
		}
	}
	if _, err := DecodeCommand(strings.NewReader(`{"machine":"m","role":"dns","action":"observe"}`)); err != nil {
		t.Fatal(err)
	}
}
