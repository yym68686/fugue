package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/testkit"
	jsonpatch "gopkg.in/evanphx/json-patch.v4"
)

func retirementFixture(t *testing.T) (declarativerelease.PlanRelease, map[string]any, map[string]any, *kubectlCluster) {
	t.Helper()
	r := declarativerelease.PlanRelease{ComponentID: "dns-client", ExpectedPreviousPresent: true, Workload: declarativerelease.Workload{APIVersion: "apps/v1", Kind: "DaemonSet", Namespace: "system", Name: "dns-agent", Container: "dns", FieldManager: "dns-declarative"}}
	var old map[string]any
	testkit.NoErr(t, json.Unmarshal([]byte(`{"apiVersion":"apps/v1","kind":"DaemonSet","metadata":{"name":"dns-agent","namespace":"system"},"spec":{"template":{"spec":{"containers":[{"name":"dns","image":"old","env":[{"name":"KEEP","value":"yes"},{"name":"RETIRED_A","value":"old-a"},{"name":"RETIRED_B","value":"old-b"}]}]}}}}`), &old))
	next := deepCopyJSONMap(t, old)
	c, _, _ := retirementContainer(next, "containers", "dns")
	c["image"] = "new"
	c["env"] = []any{map[string]any{"name": "KEEP", "value": "yes"}, map[string]any{"name": "NEW", "value": "new"}}
	set := func(item map[string]any) []byte {
		return mustJSON(t, map[string]any{"apiVersion": "release.fugue.dev/v2", "kind": "ComponentResourceSet", "items": []any{item}})
	}
	cluster := &kubectlCluster{}
	testkit.NoErr(t, cluster.BindManifestTransition(r, set(next), set(old)))
	return r, old, next, cluster
}
func retirementLive(t *testing.T, r declarativerelease.PlanRelease, old map[string]any) map[string]any {
	live := deepCopyJSONMap(t, old)
	m := mapField(live, "metadata")
	m["uid"], m["resourceVersion"], m["generation"] = "uid-one", "41", json.Number("7")
	entries := map[string]any{}
	c, _, _ := retirementContainer(old, "containers", "dns")
	for _, raw := range anySlice(c["env"]) {
		name := stringValue(mapFieldValue(raw, "name"))
		entries[`k:{"name":"`+name+`"}`] = map[string]any{".": map[string]any{}, "f:name": map[string]any{}, "f:value": map[string]any{}}
	}
	fields := map[string]any{"f:spec": map[string]any{"f:template": map[string]any{"f:spec": map[string]any{"f:containers": map[string]any{`k:{"name":"dns"}`: map[string]any{"f:env": entries}}}}}}
	m["managedFields"] = []any{map[string]any{"manager": r.Workload.FieldManager, "operation": "Apply", "fieldsV1": fields}, map[string]any{"manager": "helm", "operation": "Update", "fieldsV1": fields}}
	return live
}
func bindRetirementCAS(t *testing.T, next, live map[string]any) map[string]any {
	desired := deepCopyJSONMap(t, next)
	d, m := mapField(desired, "metadata"), mapField(live, "metadata")
	d["uid"], d["resourceVersion"] = m["uid"], m["resourceVersion"]
	return desired
}

func TestEnvironmentRetirementPatchAndRollbackAreManifestBound(t *testing.T) {
	r, old, next, cluster := retirementFixture(t)
	live := retirementLive(t, r, old)
	desired := bindRetirementCAS(t, next, live)
	retired := cluster.envRetirements[retirementResourceKey(desired)]
	testkit.Require(t, len(retired) == 2, "forward deletion authority", retired)
	patch, expected, err := retirementPatch(desired, live, r.Workload.FieldManager, retired)
	testkit.NoErr(t, err)
	p, err := jsonpatch.DecodePatch(mustJSON(t, patch))
	testkit.NoErr(t, err)
	actual, err := p.Apply(mustJSON(t, live))
	testkit.NoErr(t, err)
	got, err := decodeJSONObject(actual)
	testkit.Require(t, !(err != nil || digestJSON(got) != digestJSON(expected)), "patch changed more than retired entries", err)
	c, _, _ := retirementContainer(got, "containers", "dns")
	testkit.Require(t, !(c["image"] != "old" || len(anySlice(c["env"])) != 1), "retirement applied target fields early")
	for _, field := range []string{"uid", "resourceVersion"} {
		changed := deepCopyJSONMap(t, live)
		mapField(changed, "metadata")[field] = "999"
		if _, err := p.Apply(mustJSON(t, changed)); err == nil {
			t.Fatal("CAS mutation accepted", field)
		}
	}
	for _, n := range []string{"RETIRED_A", "RETIRED_B"} {
		changed := deepCopyJSONMap(t, live)
		c, _, _ := retirementContainer(changed, "containers", "dns")
		for _, raw := range anySlice(c["env"]) {
			e := raw.(map[string]any)
			if e["name"] == n {
				e["value"] = "raced"
			}
		}
		if _, err := p.Apply(mustJSON(t, changed)); err == nil {
			t.Fatal("changed old value accepted")
		}
	}
	reverse := cluster.envRetirements[retirementResourceKey(old)]
	testkit.Require(t, !(len(reverse) != 1 || reverse[0].Entry["name"] != "NEW"), "rollback lacks exact inverse authority", reverse)
	changed := deepCopyJSONMap(t, next)
	c, _, _ = retirementContainer(changed, "containers", "dns")
	c["image"] = "unreviewed"
	testkit.Require(t, len(cluster.envRetirements[retirementResourceKey(changed)]) == 0, "altered target inherited retirement authority")
}

func TestCommittedEnvironmentRetirementRequiresBoundLiveTarget(t *testing.T) {
	for _, scenario := range []string{"retired", "no retirement", "retired value remains", "foreign spec", "foreign generation", "foreign UID", "changed object", "missing observation", "read failure"} {
		t.Run(scenario, func(t *testing.T) {
			r, old, next, _ := retirementFixture(t)
			r.Workload.Kind = "Deployment"
			old["kind"], next["kind"] = "Deployment", "Deployment"
			id := declarativerelease.ResourceIdentity{APIVersion: "apps/v1", Kind: "Deployment", Namespace: r.Workload.Namespace, Name: r.Workload.Name}
			set := func(item map[string]any) []byte {
				return mustJSON(t, map[string]any{"apiVersion": "release.fugue.dev/v2", "kind": "ComponentResourceSet", "items": []any{item}})
			}
			live := retirementLive(t, r, next)
			meta := mapField(live, "metadata")
			meta["generation"], meta["resourceVersion"] = json.Number("9"), "43"
			if scenario == "retired value remains" {
				container, _, _ := retirementContainer(live, "containers", "dns")
				container["env"] = append(anySlice(container["env"]), map[string]any{"name": "RETIRED_A", "value": "old-a"})
			}
			if scenario == "foreign spec" {
				container, _, _ := retirementContainer(live, "containers", "dns")
				container["image"] = "foreign"
			}
			final := declarativerelease.Observation{Primary: id, UID: "uid-one", Generation: 9, Resources: []declarativerelease.ResourceObservation{
				{Identity: id, UID: "uid-one", Present: true, Generation: 9, ObjectDigest: digestJSON(sanitizeObservedResource(live))},
			}}
			switch scenario {
			case "no retirement":
				old = deepCopyJSONMap(t, next)
			case "foreign generation":
				meta["generation"] = json.Number("10")
			case "foreign UID":
				meta["uid"] = "foreign"
			case "changed object":
				meta["labels"] = map[string]any{"unreviewed": "change"}
			case "missing observation":
				final.Resources = nil
			}
			calls := 0
			cluster := &kubectlCluster{readAttempts: 1, readCommand: func(_ context.Context, _ []byte, _ string, args ...string) ([]byte, error) {
				calls++
				testkit.Requiref(t, !(len(args) < 3 || args[0] != "get" || args[1] != "deployment" || args[2] != id.Name), "unexpected recovery command: %v", args)
				if scenario == "read failure" {
					return nil, errors.New("unavailable")
				}
				return mustJSON(t, live), nil
			}}
			err := cluster.VerifyCommittedEnvironmentRetirement(t.Context(), r, final, set(next), set(old))
			testkit.Requiref(t, (err == nil) == (scenario == "retired"), "unexpected retirement verification result: %v", err)
			testkit.Requiref(t, !(scenario == "retired" && calls != 1), "expected one read, got %d", calls)
		})
	}
}

func TestEnvironmentRetirementRejectsDriftAndForeignOwnership(t *testing.T) {
	r, old, next, cluster := retirementFixture(t)
	base := retirementLive(t, r, old)
	desired := bindRetirementCAS(t, next, base)
	retired := cluster.envRetirements[retirementResourceKey(desired)]
	for _, scenario := range []string{"uid", "rv", "value", "unknown-owner", "lost-owner", "duplicate", "value-from"} {
		t.Run(scenario, func(t *testing.T) {
			live := deepCopyJSONMap(t, base)
			m := mapField(live, "metadata")
			c, _, _ := retirementContainer(live, "containers", "dns")
			env := anySlice(c["env"])
			entry := env[1].(map[string]any)
			switch scenario {
			case "uid":
				m["uid"] = "other"
			case "rv":
				m["resourceVersion"] = "42"
			case "value":
				entry["value"] = "raced"
			case "unknown-owner":
				m["managedFields"].([]any)[1].(map[string]any)["manager"] = "unknown"
			case "lost-owner":
				m["managedFields"] = m["managedFields"].([]any)[1:]
			case "duplicate":
				c["env"] = append(env, entry)
			case "value-from":
				delete(entry, "value")
				entry["valueFrom"] = map[string]any{"secretKeyRef": map[string]any{"name": "private", "key": "value"}}
			}
			if _, _, err := retirementPatch(desired, live, r.Workload.FieldManager, retired); err == nil {
				t.Fatal("unreviewed deletion accepted")
			}
		})
	}
}

func TestEnvironmentRetirementStatusUpdateBeforeScalarTransferKeepsCASBound(t *testing.T) {
	for _, drift := range []bool{false, true} {
		t.Run(fmt.Sprintf("spec_drift_%t", drift), func(t *testing.T) {
			release, old, next, cluster := retirementFixture(t)
			container, _, _ := retirementContainer(next, "containers", "dns")
			container["env"].([]any)[0].(map[string]any)["value"] = "updated"
			set := func(value map[string]any) []byte {
				return mustJSON(t, map[string]any{"apiVersion": "release.fugue.dev/v2", "kind": "ComponentResourceSet", "items": []any{value}})
			}
			testkit.NoErr(t, cluster.BindManifestTransition(release, set(next), set(old)))
			live := retirementLive(t, release, old)
			desired := bindRetirementCAS(t, next, live)
			_, retired, err := retirementPatch(desired, live, release.Workload.FieldManager, cluster.envRetirements[retirementResourceKey(desired)])
			testkit.NoErr(t, err)
			mapField(retired, "metadata")["resourceVersion"], mapField(retired, "metadata")["generation"] = "42", json.Number("8")
			statusUpdate := deepCopyJSONMap(t, retired)
			mapField(statusUpdate, "metadata")["resourceVersion"] = "43"
			statusUpdate["status"] = map[string]any{"observedGeneration": json.Number("8")}
			if drift {
				container, _, _ := retirementContainer(statusUpdate, "containers", "dns")
				container["image"] = "foreign"
			}
			transferred := deepCopyJSONMap(t, statusUpdate)
			mapField(transferred, "metadata")["resourceVersion"], mapField(transferred, "metadata")["generation"] = "44", json.Number("9")
			container, _, _ = retirementContainer(transferred, "containers", "dns")
			container["env"].([]any)[0].(map[string]any)["value"] = "updated"
			beforeTransfer := deepCopyJSONMap(t, desired)
			mapField(beforeTransfer, "metadata")["resourceVersion"] = "43"
			conflict := errors.New(`Apply failed with 1 conflict: conflict with "helm" using apps/v1: .spec.template.spec.containers[name="dns"].env[name="KEEP"].value`)
			expected, expectedErr := expectedStateAfterOwnershipTransfer(beforeTransfer, statusUpdate, transferred, ownershipConvergencePointers(release, declarativerelease.ResourceIdentity{APIVersion: "apps/v1", Kind: "DaemonSet", Namespace: "system", Name: "dns-agent"}, desired), release.Workload.FieldManager, conflict)
			if !drift && (expectedErr != nil || digestJSON(sanitizeObservedResource(expected)) != digestJSON(sanitizeObservedResource(transferred))) {
				t.Fatalf("fixture transfer mismatch: %v expected=%s actual=%s", expectedErr, mustJSON(t, expected), mustJSON(t, transferred))
			}
			if !drift && digestJSON(sanitizeObservedResource(retired)) != digestJSON(sanitizeObservedResource(statusUpdate)) {
				t.Fatalf("fixture status mismatch: before=%s after=%s", mustJSON(t, retired), mustJSON(t, statusUpdate))
			}
			directory := t.TempDir()
			t.Setenv("RETIRE_SEQUENCE_DIR", directory)
			for filename, value := range map[string]map[string]any{"live": live, "retired": retired, "status": statusUpdate, "transferred": transferred} {
				testkit.NoErr(t, os.WriteFile(filepath.Join(directory, filename), mustJSON(t, value), 0600))
			}
			program := `#!/bin/sh
set -eu
directory="$RETIRE_SEQUENCE_DIR"
case "$1" in
get)
  if [ -f "$directory/patch-two" ]; then cat "$directory/transferred"
  elif [ -f "$directory/patch-one" ]; then cat "$directory/status"
  else cat "$directory/live"; fi;;
patch)
  if [ -f "$directory/patch-one" ]; then touch "$directory/patch-two"; cat "$directory/transferred"
  else touch "$directory/patch-one"; cat "$directory/retired"; fi;;
apply)
  if [ -f "$directory/apply-one" ]; then cat > "$directory/applied"; printf '{}'
  else touch "$directory/apply-one"; cat > /dev/null
    printf 'Apply failed with 1 conflict: conflict with "helm" using apps/v1: .spec.template.spec.containers[name="dns"].env[name="KEEP"].value' >&2
    exit 1; fi;;
*) exit 43;;
esac
`
			binary := filepath.Join(directory, "kubectl")
			testkit.NoErr(t, os.WriteFile(binary, []byte(program), 0700))
			cluster.kubectl, cluster.timeout = binary, time.Second
			identity := declarativerelease.ResourceIdentity{APIVersion: "apps/v1", Kind: "DaemonSet", Namespace: "system", Name: "dns-agent"}
			err = cluster.applyResourceWithOwnershipConvergence(context.Background(), release, identity, desired, mustJSON(t, desired), false)
			if drift {
				testkit.Require(t, err != nil, "foreign spec edit accepted as status-only RV movement")
				if _, err := os.Stat(filepath.Join(directory, "patch-two")); !os.IsNotExist(err) {
					t.Fatal("ownership mutation occurred after foreign spec drift")
				}
				return
			}
			testkit.NoErr(t, err)
			raw, err := os.ReadFile(filepath.Join(directory, "applied"))
			testkit.NoErr(t, err)
			applied, err := decodeJSONObject(raw)
			testkit.Require(t, !(err != nil || mapField(applied, "metadata")["uid"] != "uid-one" || mapField(applied, "metadata")["resourceVersion"] != "44"), "final SSA was not bound to exact post-transfer identity", err)
		})
	}
}

func TestEnvironmentRetirementDryRunDoesNotWriteAndApplyRebindsOnlyReviewedChange(t *testing.T) {
	for _, scenario := range []string{"dry-run", "apply", "response-loss", "extra-change", "wrong-generation"} {
		t.Run(scenario, func(t *testing.T) {
			r, old, next, cluster := retirementFixture(t)
			live := retirementLive(t, r, old)
			desired := bindRetirementCAS(t, next, live)
			_, fresh, err := retirementPatch(desired, live, r.Workload.FieldManager, cluster.envRetirements[retirementResourceKey(desired)])
			testkit.NoErr(t, err)
			if scenario != "dry-run" {
				m := mapField(fresh, "metadata")
				m["resourceVersion"], m["generation"] = "42", json.Number("8")
			}
			if scenario == "extra-change" {
				c, _, _ := retirementContainer(fresh, "containers", "dns")
				c["image"] = "foreign"
			}
			if scenario == "wrong-generation" {
				mapField(fresh, "metadata")["generation"] = json.Number("9")
			}
			d := t.TempDir()
			script := filepath.Join(d, "kubectl")
			log := filepath.Join(d, "calls")
			t.Setenv("RETIRE_TEST_LIVE", string(mustJSON(t, live)))
			t.Setenv("RETIRE_TEST_FRESH", string(mustJSON(t, fresh)))
			t.Setenv("RETIRE_TEST_LOG", log)
			t.Setenv("RETIRE_TEST_MODE", scenario)
			program := `#!/bin/sh
set -eu
printf '%s\n' "$*" >> "$RETIRE_TEST_LOG"
case "$1" in
 get) printf '%s' "$RETIRE_TEST_LIVE";;
 patch) if [ "$RETIRE_TEST_MODE" = response-loss ]; then exit 42; fi
        printf '%s' "$RETIRE_TEST_FRESH";;
 *) exit 43;;
esac
`
			testkit.NoErr(t, os.WriteFile(script, []byte(program), 0700))
			cluster.kubectl, cluster.timeout = script, time.Second
			id := declarativerelease.ResourceIdentity{APIVersion: "apps/v1", Kind: "DaemonSet", Namespace: "system", Name: "dns-agent"}
			output, _, _, err := cluster.retireEnvironment(context.Background(), r, id, desired, mustJSON(t, desired), scenario == "dry-run")
			if scenario == "response-loss" || scenario == "extra-change" || scenario == "wrong-generation" {
				testkit.Require(t, err != nil, "unproven patch accepted")
				return
			}
			testkit.NoErr(t, err)
			rv := "42"
			if scenario == "dry-run" {
				rv = "41"
			}
			testkit.Require(t, mapField(output, "metadata")["resourceVersion"] == rv, "incorrect rebind")
			calls, _ := os.ReadFile(log)
			testkit.Require(t, strings.Contains(string(calls), "--dry-run=server") == (scenario == "dry-run"), "dry-run mutated cluster")
		})
	}
}

func TestEnvironmentRetirementFirstInstallHasNoDeletionAuthority(t *testing.T) {
	r, _, next, c := retirementFixture(t)
	r.ExpectedPreviousPresent = false
	if err := c.BindManifestTransition(r, mustJSON(t, next), []byte(`{"apiVersion":"release.fugue.dev/v2","kind":"ComponentResourceSet","items":null}`)); err != nil || len(c.envRetirements) != 0 {
		t.Fatal("bootstrap retained deletion authority", err)
	}
}

func TestCompletedRetirementReplayRequiresExactAppliedDeclaration(t *testing.T) {
	release, old, next, cluster := retirementFixture(t)
	before := retirementLive(t, release, old)
	desired := bindRetirementCAS(t, next, before)
	live := bindRetirementCAS(t, next, before)
	mapField(live, "metadata")["resourceVersion"] = "55"
	retired := cluster.envRetirements[retirementResourceKey(desired)]
	rebound, complete := completedRetirementReplay(desired, live, retired)
	testkit.Require(t, !(!complete || mapField(rebound, "metadata")["resourceVersion"] != "55" || mapField(desired, "metadata")["resourceVersion"] != "41"), "restaging did not preserve immutable desired state and bind applied live state")
	for _, scenario := range []string{"recreated", "image drift", "retirement incomplete", "desired missing", "duplicate environment"} {
		t.Run(scenario, func(t *testing.T) {
			changed := deepCopyJSONMap(t, live)
			container, _, _ := retirementContainer(changed, "containers", "dns")
			switch scenario {
			case "recreated":
				mapField(changed, "metadata")["uid"] = "foreign"
			case "image drift":
				container["image"] = "foreign"
			case "retirement incomplete":
				container["env"] = append(anySlice(container["env"]), retired[0].Entry)
			case "desired missing":
				container["env"] = anySlice(container["env"])[:1]
			case "duplicate environment":
				container["env"] = append(anySlice(container["env"]), anySlice(container["env"])[0])
			}
			if _, complete := completedRetirementReplay(desired, changed, retired); complete {
				t.Fatal("drifted restaging was accepted")
			}
		})
	}
}

func TestEnvironmentRetirementLeavesReferenceChangesToOrdinarySSA(t *testing.T) {
	r, old, next, cluster := retirementFixture(t)
	c, _, _ := retirementContainer(next, "containers", "dns")
	c["env"] = append(anySlice(c["env"]), map[string]any{"name": "REFERENCE", "valueFrom": map[string]any{"secretKeyRef": map[string]any{"name": "credentials", "key": "token"}}})
	set := func(item map[string]any) []byte {
		return mustJSON(t, map[string]any{"apiVersion": "release.fugue.dev/v2", "kind": "ComponentResourceSet", "items": []any{item}})
	}
	if err := cluster.BindManifestTransition(r, set(next), set(old)); err != nil {
		t.Fatal("normal reference addition was blocked", err)
	}
	reverse := cluster.envRetirements[retirementResourceKey(old)]
	testkit.Require(t, !(len(reverse) != 1 || reverse[0].Entry["name"] != "NEW"), "reference deletion entered literal retirement bridge")
}

func TestEnvironmentRetirementAcceptsOnlyKubernetesEmptyStringDefault(t *testing.T) {
	r, old, next, cluster := retirementFixture(t)
	live := retirementLive(t, r, old)
	desired := bindRetirementCAS(t, next, live)
	retired := cluster.envRetirements[retirementResourceKey(desired)]
	for i := range retired {
		retired[i].Entry["value"] = ""
	}
	c, _, _ := retirementContainer(live, "containers", "dns")
	for _, raw := range anySlice(c["env"]) {
		entry := raw.(map[string]any)
		if strings.HasPrefix(stringValue(entry["name"]), "RETIRED_") {
			delete(entry, "value")
		}
	}
	if _, _, err := retirementPatch(desired, live, r.Workload.FieldManager, retired); err != nil {
		t.Fatal("API omitted literal empty value rejected", err)
	}
	anySlice(c["env"])[1].(map[string]any)["valueFrom"] = map[string]any{"fieldRef": map[string]any{"fieldPath": "metadata.name"}}
	if _, _, err := retirementPatch(desired, live, r.Workload.FieldManager, retired); err == nil {
		t.Fatal("reference treated as empty literal")
	}
}

func TestEnvironmentRetirementApplyRetriesOnlyObservationCASUpdates(t *testing.T) {
	for _, scenario := range []string{"status-only", "spec-race", "uid-race", "generation-race", "exhausted"} {
		t.Run(scenario, func(t *testing.T) {
			r, old, next, cluster := retirementFixture(t)
			live := retirementLive(t, r, old)
			desired := bindRetirementCAS(t, next, live)
			_, patched, err := retirementPatch(desired, live, r.Workload.FieldManager, cluster.envRetirements[retirementResourceKey(desired)])
			testkit.NoErr(t, err)
			mapField(patched, "metadata")["resourceVersion"] = "42"
			mapField(patched, "metadata")["generation"] = json.Number("8")
			latest := deepCopyJSONMap(t, patched)
			m := mapField(latest, "metadata")
			m["resourceVersion"] = "43"
			latest["status"] = map[string]any{"numberReady": 0}
			switch scenario {
			case "spec-race":
				c, _, _ := retirementContainer(latest, "containers", "dns")
				c["image"] = "raced"
			case "uid-race":
				m["uid"] = "replacement"
			case "generation-race":
				m["generation"] = json.Number("9")
			}
			d := t.TempDir()
			script := filepath.Join(d, "kubectl")
			t.Setenv("RETIRE_APPLY_DIR", d)
			t.Setenv("RETIRE_APPLY_MODE", scenario)
			for n, v := range map[string]map[string]any{"live": live, "patched": patched, "latest": latest} {
				testkit.NoErr(t, os.WriteFile(filepath.Join(d, n), mustJSON(t, v), 0600))
			}
			program := `#!/bin/sh
set -eu
case "$1" in
 get)
  if [ -f "$RETIRE_APPLY_DIR/patch-done" ]; then
   cat "$RETIRE_APPLY_DIR/latest"
  else cat "$RETIRE_APPLY_DIR/live"; fi;;
 patch) touch "$RETIRE_APPLY_DIR/patch-done";cat "$RETIRE_APPLY_DIR/patched";;
 apply)
  if [ -f "$RETIRE_APPLY_DIR/apply-count" ]; then n=$(cat "$RETIRE_APPLY_DIR/apply-count"); else n=0; fi
  n=$((n+1));printf '%s' "$n" > "$RETIRE_APPLY_DIR/apply-count"
  cat > "$RETIRE_APPLY_DIR/request-$n"
  if [ "$n" -eq 1 ] || [ "$RETIRE_APPLY_MODE" = exhausted ]; then
   printf 'Operation cannot be fulfilled: the object has been modified\n' >&2;exit 1
  fi
  cat "$RETIRE_APPLY_DIR/latest";;
 *) exit 43;;
esac
`
			testkit.NoErr(t, os.WriteFile(script, []byte(program), 0700))
			cluster.kubectl, cluster.timeout = script, time.Second
			id := declarativerelease.ResourceIdentity{APIVersion: "apps/v1", Kind: "DaemonSet", Namespace: "system", Name: "dns-agent"}
			err = cluster.applyResourceWithOwnershipConvergence(context.Background(), r, id, desired, mustJSON(t, desired), false)
			countRaw, _ := os.ReadFile(filepath.Join(d, "apply-count"))
			count := string(countRaw)
			if scenario == "status-only" {
				testkit.Require(t, !(err != nil || count != "2"), "safe status race not retried", count, err)
				raw, _ := os.ReadFile(filepath.Join(d, "request-2"))
				retry, _ := decodeJSONObject(raw)
				testkit.Require(t, mapField(retry, "metadata")["resourceVersion"] == "43", "retry CAS not refreshed")
				c, _, _ := retirementContainer(retry, "containers", "dns")
				testkit.Require(t, c["image"] == "new", "retry lost reviewed target")
			} else {
				testkit.Require(t, err != nil, "unsafe race accepted")
				testkit.Require(t, !(scenario != "exhausted" && count != "1"), "spec drift retried", count)
				testkit.Require(t, !(scenario == "exhausted" && !strings.Contains(err.Error(), "object has been modified")), "original conflict lost", err)
			}
		})
	}
}
