package main

import (
	"errors"
	"strings"
	"testing"

	"fugue/internal/declarativerelease"
	jsonpatch "gopkg.in/evanphx/json-patch.v4"
)

func TestSharedTolerationsChangeWithImageInOneFencedUpdate(t *testing.T) {
	mgr := "fixture-release"
	workload := declarativerelease.Workload{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "fixture", Name: "authority", FieldManager: mgr, Container: "authority"}
	release := declarativerelease.PlanRelease{Workload: workload}
	id := declarativerelease.ResourceIdentity{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "fixture", Name: "authority"}
	imagePath := "/spec/template/spec/containers[name=authority]/image"
	meta := map[string]any{"name": "authority", "namespace": "fixture", "uid": "identity", "resourceVersion": "120", "generation": 2}
	selector := map[string]any{"fugue.io/role.edge": "true"}
	tenant := map[string]any{"key": "fugue.io/tenant", "operator": "Exists", "effect": "NoSchedule"}
	edge := map[string]any{"key": "fugue.io/dedicated", "operator": "Equal", "value": "edge", "effect": "NoSchedule"}
	spec := map[string]any{"nodeSelector": selector, "tolerations": []any{tenant, edge}, "containers": []any{map[string]any{"name": "authority", "image": "fixture@sha256:" + strings.Repeat("b", 64)}}}
	desired := map[string]any{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": meta, "spec": map[string]any{"template": map[string]any{"spec": spec}}}
	before := deepCopyJSONMap(t, desired)
	fields := func(name, op string, paths ...string) map[string]any {
		return map[string]any{"operation": op, "manager": name, "fieldsV1": managedFieldsTree(t, paths), "fieldsType": "FieldsV1", "apiVersion": "apps/v1"}
	}
	owners := []any{fields(mgr, "Apply", tolerationsPath), fields("before-first-apply", "Update", tolerationsPath, "/spec/replicas"), fields(mgr, "Update", imagePath)}
	mapField(before, "metadata")["managedFields"] = owners
	old := placementSpec(before)
	old["tolerations"] = []any{tenant}
	anySlice(old["containers"])[0].(map[string]any)["image"] = "fixture@sha256:" + strings.Repeat("a", 64)
	allowed := ownershipConvergencePointers(release, id, desired)
	conflict := errors.New("Apply failed with 2 conflicts: conflicts with \"before-first-apply\" using apps/v1:\n - .spec.template.spec.tolerations\nconflicts with \"fixture-release\" using apps/v1:\n - .spec.template.spec.containers[name=\"authority\"].image")
	if err := validateEmergencyOwnershipConflictEvidence(desired, before, allowed, mgr, conflict); err != nil {
		t.Fatal(err)
	}
	ops, ok, err := nextOwnershipTransferPatch(desired, before, allowed, mgr, conflict)
	if err != nil || !ok {
		t.Fatalf("patch not planned: %v", err)
	}
	patch, err := jsonpatch.DecodePatch(mustJSON(t, ops))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := patch.Apply(mustJSON(t, before))
	if err != nil {
		t.Fatal(err)
	}
	after, err := decodeJSONObject(raw)
	if err != nil {
		t.Fatal(err)
	}
	latest := mapField(after, "metadata")
	latest["resourceVersion"] = "121"
	latest["generation"] = int64Value(mapField(before, "metadata")["generation"]) + 1
	expected, err := expectedStateAfterOwnershipTransfer(desired, before, after, allowed, mgr, conflict)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rebindDesiredResourceVersionAfterScalarTransfer(desired, expected, after); err != nil {
		t.Fatal(err)
	}
	if digestJSON(placementSpec(after)) != digestJSON(spec) {
		t.Fatal("partial placement or image update")
	}
	if _, err := patch.Apply(mustJSON(t, after)); err == nil {
		t.Fatal("patch was replayable")
	}
	for _, ptr := range []string{"uid", "resourceVersion"} {
		drift := deepCopyJSONMap(t, before)
		mapField(drift, "metadata")[ptr] = "1234"
		if _, err := patch.Apply(mustJSON(t, drift)); err == nil {
			t.Fatal("patch accepted changed " + ptr)
		}
	}
	for reason, change := range map[string]func(map[string]any){
		"different tenant": func(m map[string]any) { placementSpec(m)["tolerations"] = []any{edge} },
		"additional owner": func(m map[string]any) {
			mapField(m, "metadata")["managedFields"] = append(owners, fields("external", "Update", tolerationsPath))
		},
		"legacy alone":           func(m map[string]any) { mapField(m, "metadata")["managedFields"] = owners[1:] },
		"different selector":     func(m map[string]any) { placementSpec(m)["nodeSelector"] = map[string]any{"other": "true"} },
		"stale resource version": func(m map[string]any) { mapField(m, "metadata")["resourceVersion"] = "123" },
	} {
		t.Run(reason, func(t *testing.T) {
			other := deepCopyJSONMap(t, before)
			change(other)
			if err := validateEmergencyOwnershipConflictEvidence(desired, other, allowed, mgr, conflict); err == nil {
				t.Fatal("accepted unsafe transition")
			}
		})
	}
	other := errors.New(strings.ReplaceAll(conflict.Error(), "before-first-apply", "kubectl-patch"))
	if err := validateEmergencyOwnershipConflictEvidence(desired, before, allowed, mgr, other); err == nil {
		t.Fatal("accepted unapproved field manager")
	}
	broad := deepCopyJSONMap(t, desired)
	placementSpec(broad)["tolerations"] = []any{tenant, map[string]any{"operator": "Exists"}}
	if err := validateEmergencyOwnershipConflictEvidence(broad, before, allowed, mgr, conflict); err == nil {
		t.Fatal("accepted broad toleration")
	}
}
