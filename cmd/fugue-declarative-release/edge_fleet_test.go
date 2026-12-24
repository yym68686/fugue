package main

import (
	"crypto/sha256"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"

	"fugue/internal/declarativerelease"
)

func TestFleetPlanPinsPolicyGuardAndManifest(t *testing.T) {
	t.Chdir(t.TempDir())
	files := []string{"authorization.json", "intent.json", "resources.json", "guard.json"}
	digest := sha256.New()
	for _, name := range files {
		fmt.Fprintf(digest, "%s\x00", name)
	}
	dir := fmt.Sprintf("%s%x", fleetRoot, digest.Sum(nil))
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	write := func(name, content string) {
		t.Helper()
		if err := os.WriteFile(dir+"/"+name, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range files {
		write(name, name)
	}
	r := declarativerelease.PlanRelease{IntentPath: dir + "/intent.json", ManifestPath: dir + "/resources.json"}
	if err := checkFleetFiles(r); err != nil {
		t.Fatal(err)
	}
	for _, name := range files {
		write(name, "changed")
		if err := checkFleetFiles(r); err == nil {
			t.Fatalf("accepted a changed %s", name)
		}
		write(name, name)
	}
	r.ManifestPath = dir + "/../../resources.json"
	if err := checkFleetFiles(r); err == nil {
		t.Fatal("accepted a manifest outside the bound directory")
	}
}

func TestFleetIntentRequiresExactHistory(t *testing.T) {
	intent := declarativerelease.Intent{APIVersion: declarativerelease.IntentAPIVersion, Kind: declarativerelease.IntentKind,
		Component: "edge-client-http3-example", Generation: 1, Rollback: "previous-git-lkg"}
	raw, err := declarativerelease.CanonicalJSON(intent)
	if err != nil {
		t.Fatal(err)
	}
	r := declarativerelease.PlanRelease{ComponentID: intent.Component, IntentGeneration: 1, IntentDigest: fmt.Sprintf("sha256:%x", sha256.Sum256(raw))}
	if _, err := previousFleetIntent(r); err != nil {
		t.Fatal(err)
	}
	r.IntentGeneration++
	if _, err := previousFleetIntent(r); err == nil {
		t.Fatal("accepted changed predecessor generation")
	}
}

func TestFleetRefusesDriftOrRollback(t *testing.T) {
	files, terminal, prior := monitorBundleFixture(t)
	raw, err := declarativerelease.CanonicalJSON(terminal)
	if err != nil {
		t.Fatal(err)
	}
	bundle, err := decodeMonitorBundle(files, raw)
	if err != nil {
		t.Fatal(err)
	}
	snap := monitorSnapshot{Bundle: bundle}
	r := prior
	r.IntentGeneration++
	r.ExpectedPreviousConfigSHA = bundle.Record.ConfigSHA
	r.ExpectedPreviousImageDigest = bundle.Artifact.TopDigest
	if err := matchFleetPredecessor(r, snap); err != nil {
		t.Fatal(err)
	}
	snap.State.RollbackStatus = "lkg-restored"
	if err := matchFleetPredecessor(r, snap); err == nil {
		t.Fatal("a rolled back release cannot advance")
	}
	snap.State.RollbackStatus = ""
	r.ExpectedPreviousImageDigest = "sha256:" + strings.Repeat("0", 64)
	if err := matchFleetPredecessor(r, snap); err == nil {
		t.Fatal("accepted changed image digest")
	}
}

func TestFleetCannotTargetOtherComponentOrOtherWriter(t *testing.T) {
	dir := fleetRoot + strings.Repeat("a", 64)
	c := declarativerelease.Component{ID: "edge-client-http3-example", IntentPath: dir + "/intent.json", ManifestPath: dir + "/resources.json",
		Artifact: declarativerelease.Artifact{Dockerfile: "Dockerfile.edge", Context: "."},
		Workload: declarativerelease.Workload{Kind: "DaemonSet", Container: "http3", Name: "fugue-edge-http3-example"}}
	if err := fleetComponent(c, dir); err != nil {
		t.Fatal(err)
	}
	c.Delivery = &declarativerelease.Delivery{Writer: "guardian"}
	if err := fleetComponent(c, dir); err == nil {
		t.Fatal("accepted a second writer")
	}
	c.Delivery = nil
	c.ID = "other"
	if err := fleetComponent(c, dir); err == nil {
		t.Fatal("accepted a non-Edge component")
	}
}

func TestFleetLaneCoversNativeSelectionAndExternalWitness(t *testing.T) {
	base := "file\tdeploy/native/manager.py\nfile\tdeploy/native/fleet.py\nfile\tdeploy/native/attempt.py\nfile\tdeploy/native/isolation.py\nfile\tdeploy/native/publication.py\n"
	want, err := fleetLaneDigest([]byte(base))
	if err != nil {
		t.Fatal(err)
	}
	for _, change := range []string{"manager", "fleet", "attempt", "isolation", "publication"} {
		if _, err := fleetLaneDigest([]byte(strings.Replace(base, change+".py", "other.py", 1))); err == nil {
			t.Errorf("missing native %s was accepted", change)
		}
		next, err := fleetLaneDigest([]byte(strings.Replace(base, "file\tdeploy/native/"+change, "other\tdeploy/native/"+change, 1)))
		if err != nil || next == want {
			t.Errorf("changed native %s did not invalidate the lane", change)
		}
	}
}

func TestFleetCannotChangeStandbyAccount(t *testing.T) {
	const before = `{"apiVersion":"release.fugue.dev/v2","kind":"ComponentResourceSet","items":[{"apiVersion":"v1","kind":"ServiceAccount","metadata":{"name":"front-standby","namespace":"system","annotations":{"fugue.pro/front-workload-uid":"u","fugue.pro/production-config-sha":"prior"}},"automountServiceAccountToken":false}]}`
	path := t.TempDir() + "/resources.json"
	for _, key := range []string{"prior", "front-standby", "false"} {
		to := "changed"
		if key == "false" {
			to = "true"
		}
		if err := os.WriteFile(path, []byte(strings.Replace(before, key, to, 1)), 0600); err != nil {
			t.Fatal(err)
		}
		if err := unchangedFrontAccount(path, []byte(before)); (err == nil) != (key == "prior") {
			t.Fatalf("Front account validation for %v: %v", key, err)
		}
	}
}

func TestFleetRollbackKeepsOnlyVerifiedFrontPlacement(t *testing.T) {
	const controller = `{"selector":{"matchLabels":{"component":"ingress","fugue.io/edge-node":"node-a"}},"template":{"metadata":{"labels":{"fugue.io/edge-node":"node-a"}},"spec":{"nodeSelector":{"kubernetes.io/hostname":"node-a"}}}}`
	const old = `{"podSelector":{"matchLabels":{"component":"ingress"}},"policyTypes":["Ingress"]}`
	const pinned = `{"podSelector":{"matchLabels":{"component":"ingress","fugue.io/edge-node":"node-a"}},"policyTypes":["Ingress"]}`
	decode := func(raw string) map[string]any {
		t.Helper()
		value, err := decodeJSONObject([]byte(raw))
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	prior := decode(old)
	if err := retainFrontNodeSelector(decode(controller), prior, decode(pinned)); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(prior, decode(pinned)) {
		t.Fatal("rollback would restore a wider diagnostic policy")
	}
	for name, changed := range map[string]string{
		"rules":     strings.Replace(pinned, "Ingress", "Egress", 1),
		"placement": strings.Replace(pinned, "node-a", "node-b", 1),
		"wider":     old,
		"workload":  strings.Replace(pinned, "ingress", "foreign", 1),
	} {
		if err := retainFrontNodeSelector(decode(controller), decode(old), decode(changed)); err == nil {
			t.Errorf("accepted %s drift", name)
		}
	}
}
