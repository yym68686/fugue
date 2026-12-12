package main

import (
	"errors"
	"testing"

	"fugue/internal/declarativerelease"
)

func TestRetiredFrontTransfer(t *testing.T) {
	var release declarativerelease.PlanRelease
	w := &release.Workload
	w.Kind, w.Container, w.Name, w.Namespace, w.APIVersion = "DaemonSet", "edge-front", "candidate", "system", "apps/v1"
	id := declarativerelease.ResourceIdentity{Kind: w.Kind, Name: w.Name, Namespace: w.Namespace, APIVersion: w.APIVersion}
	desired, err := decodeJSONObject([]byte(`{"metadata":{"uid":"u","resourceVersion":"12"},"spec":{"template":{"spec":{"nodeSelector":{"kubernetes.io/hostname":"node"}}}}}`))
	if err != nil {
		t.Fatal(err)
	}
	live, err := decodeJSONObject([]byte(`{"metadata":{"uid":"u","resourceVersion":"12","generation":3,"managedFields":[{"manager":"kubectl-patch","operation":"Update","fieldsV1":{"f:spec":{"f:template":{"f:spec":{"f:nodeSelector":{}}}}}}]},"spec":{"template":{"spec":{"nodeSelector":{"fugue.io/retired-slot":"true"}}}},"status":{"observedGeneration":3,"desiredNumberScheduled":0,"currentNumberScheduled":0,"numberReady":0,"numberMisscheduled":0}}`))
	if err != nil {
		t.Fatal(err)
	}
	conflict := errors.New(`error: Apply failed with 1 conflict: conflict with "kubectl-patch" using apps/v1: .spec.template.spec.nodeSelector`)
	if !retiredFrontTransfer(release, id, desired, live, conflict) {
		t.Fatal("retired candidate rejected")
	}
	if retiredFrontTransfer(release, id, desired, live, errors.New(conflict.Error()+"\n"+conflict.Error())) {
		t.Fatal("multiple conflicts accepted")
	}
	for key, value := range map[string]any{"resourceVersion": "13", "uid": "other", "managedFields": nil, "numberReady": int64(1)} {
		section := mapField(live, "metadata")
		if key == "numberReady" {
			section = mapField(live, "status")
		}
		old := section[key]
		section[key] = value
		if retiredFrontTransfer(release, id, desired, live, conflict) {
			t.Fatalf("accepted changed %s", key)
		}
		section[key] = old
	}
}

func TestDegradedDaemonSetRetainsControllerStatus(t *testing.T) {
	var release declarativerelease.PlanRelease
	release.Workload.Kind = "DaemonSet"
	release.Workload.Container = "edge-front"
	raw := []byte(`{"metadata":{"generation":7},"spec":{"template":{"spec":{"containers":[{"name":"edge-front","image":"example"}]}}},"status":{"observedGeneration":6,"desiredNumberScheduled":3,"numberReady":2,"numberAvailable":1,"updatedNumberScheduled":2,"numberUnavailable":2}}`)
	obs, err := parseDegradedObservation(raw, release)
	if err != nil || obs.Generation != 7 || obs.ObservedGeneration != 0 || obs.Desired != 0 || obs.Ready != 0 || obs.Available != 0 || obs.Updated != 0 || obs.Unavailable != 0 {
		t.Fatalf("degraded identity must exclude health state: %+v %v", obs, err)
	}
}

func TestRetiredFrontControllerStatus(t *testing.T) {
	status := map[string]any{"observedGeneration": int64(6), "currentNumberScheduled": int64(0), "desiredNumberScheduled": int64(0), "numberReady": int64(0), "numberMisscheduled": int64(0)}
	live := map[string]any{"metadata": map[string]any{"generation": int64(6)}, "status": status}
	if err := verifyRetiredFrontStatus(live); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"observedGeneration", "currentNumberScheduled", "numberReady", "numberAvailable", "numberMisscheduled"} {
		old := status[key]
		status[key] = int64(1)
		if verifyRetiredFrontStatus(live) == nil {
			t.Fatalf("accepted invalid %s", key)
		}
		status[key] = old
	}
	delete(status, "desiredNumberScheduled")
	if verifyRetiredFrontStatus(live) == nil {
		t.Fatal("accepted missing desired count")
	}
}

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
