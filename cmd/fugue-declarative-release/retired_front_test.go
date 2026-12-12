package main

import (
	"testing"

	"fugue/internal/declarativerelease"
)

func TestRetiredFrontSelector(t *testing.T) {
	resource := func(selector map[string]any, network bool) map[string]any {
		pod := map[string]any{"nodeSelector": selector, "hostNetwork": network}
		return map[string]any{"spec": map[string]any{"template": map[string]any{"spec": pod}}}
	}
	desired := resource(map[string]any{"kubernetes.io/hostname": "node"}, false)
	for _, invalid := range []map[string]any{nil, {"fugue.io/retired-slot": "false"}, {"fugue.io/retired-slot": "true", "extra": "true"}} {
		if matchRetiredSelector(desired, resource(invalid, false)) == nil {
			t.Fatal("accepted unexpected selector")
		}
	}
	selector := map[string]any{"fugue.io/retired-slot": "true"}
	live := resource(selector, false)
	if err := matchRetiredSelector(desired, live); err != nil {
		t.Fatal(err)
	}
	if diff := declarativerelease.ResourceDesiredMismatch(desired, live); diff != "" {
		t.Fatal(diff)
	}
	if declarativerelease.ResourceDesiredMismatch(desired, resource(selector, true)) == "" {
		t.Fatal("accepted network drift")
	}
}
