package main

import (
	"crypto/sha256"
	"fmt"
	"os"
	"testing"

	"fugue/internal/declarativerelease"
)

func TestProductionWorkerTargetsBindDeclaredManifest(t *testing.T) {
	t.Chdir("../..")
	registry, err := loadProductionRegistry("deploy/releases/components.json")
	if err != nil {
		t.Fatal(err)
	}
	var selected []declarativerelease.PlanRelease
	for _, c := range registry.Components {
		if c.Workload.Container != "edge" && c.Transition == nil {
			continue
		}
		r := declarativerelease.PlanRelease{ComponentID: c.ID, IntentPath: c.IntentPath, Workload: c.Workload, ManifestPath: c.ManifestPath, ManifestVariables: c.ManifestVariables, Transition: c.Transition, Delivery: c.Delivery}
		if c.Transition != nil {
			r.WorkerTarget = &declarativerelease.WorkerTarget{Scope: "group", Group: c.Transition.EdgeGroupAB.GroupID}
		}
		selected = append(selected, r)
	}
	if err := bindWorkerTargets(registry, selected); err != nil {
		t.Fatal(err)
	}
	for _, r := range selected {
		t.Run(r.ComponentID, func(t *testing.T) {
			if r.WorkerTarget == nil {
				t.Fatal("unscoped Worker release")
			}
			if err := r.ValidateWorkerTarget(); err != nil {
				t.Fatal(err)
			}
			if _, err := checkedManifest(r); err != nil {
				t.Fatal(err)
			}
			if r.WorkerTarget.Scope == "node" {
				r.WorkerTarget.Node += "-moved"
				if _, err := checkedManifest(r); err == nil {
					t.Fatal("changed node accepted")
				}
			} else {
				r.WorkerTarget.Group = "cell-wrong"
				if r.ValidateWorkerTarget() == nil {
					t.Fatal("changed group accepted")
				}
			}
		})
	}
}

func TestNewNodeRequiresOnlyADeclaration(t *testing.T) {
	t.Chdir(t.TempDir())
	r := declarativerelease.PlanRelease{ComponentID: "edge-worker-demo", IntentPath: "intent.json", ManifestPath: "resources.json", Workload: declarativerelease.Workload{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "test", Name: "example", Container: "edge", Replicas: 1, RolloutMode: "rolling"}}
	raw := []byte(`{"apiVersion":"release.fugue.dev/v2","kind":"ComponentResourceSet","items":[{
		"apiVersion":"apps/v1","kind":"Deployment","metadata":{"namespace":"test","name":"example"},
		"spec":{"replicas":1,"strategy":{"type":"RollingUpdate"},"template":{
			"metadata":{"labels":{"fugue.io/edge-group-id":"cell-test","fugue.io/edge-slot":"b"}},
			"spec":{"nodeSelector":{"kubernetes.io/hostname":"fixture-one"},"containers":[{"name":"edge","image":"image"}]}
		}}
	}]}`)
	if err := os.WriteFile(r.ManifestPath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	got, err := nodeWorkerTarget(r, raw)
	if err != nil || got.Node != "fixture-one" || got.Slot != "b" {
		t.Fatalf("%+v %v", got, err)
	}
	if err := os.WriteFile("idle-slot.json", []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := nodeWorkerTarget(r, raw); err == nil {
		t.Fatal("candidate accepted an unrelated slot replacement")
	}
}

func TestUnreadyFrontPinsAnExplicitImageAndIsolationCheck(t *testing.T) {
	t.Chdir(t.TempDir())
	r := declarativerelease.PlanRelease{IntentPath: "intent.json", Workload: declarativerelease.Workload{Namespace: "system", Name: "front"}}
	guard := []byte(`{"namespace":"system","daemonSet":"front","unready":true,"verifyImagesBeforeRoll":true}`)
	r.UnreadyFrontGuardDigest = fmt.Sprintf("sha256:%x", sha256.Sum256(guard))
	if checkFrontGuard(r) == nil {
		t.Fatal("accepted missing guard")
	}
	if err := os.WriteFile("unselected-front.json", guard, 0600); err != nil {
		t.Fatal(err)
	}
	if err := checkFrontGuard(r); err != nil {
		t.Fatal(err)
	}
	r.Workload.Name = "other"
	if checkFrontGuard(r) == nil {
		t.Fatal("accepted a different controller")
	}
	r.Workload.Name = "front"
	changed := []byte(`{"namespace":"system","daemonSet":"front","unready":true}`)
	if err := os.WriteFile("unselected-front.json", changed, 0600); err != nil {
		t.Fatal(err)
	}
	if checkFrontGuard(r) == nil {
		t.Fatal("accepted guard drift")
	}
	r.UnreadyFrontGuardDigest = fmt.Sprintf("sha256:%x", sha256.Sum256(changed))
	if checkFrontGuard(r) == nil {
		t.Fatal("accepted recovery without node image verification")
	}
}
