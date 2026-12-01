package declarativerelease

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestProductionEdgeWorkersHaveGenericPublicRouteCanary(t *testing.T) {
	baseFile, err := os.Open("../../deploy/releases/components.json")
	if err != nil {
		t.Fatal(err)
	}
	base, err := DecodeRegistry(baseFile)
	_ = baseFile.Close()
	if err != nil {
		t.Fatal(err)
	}
	edgeFile, err := os.Open("../../deploy/releases/edge-groups.json")
	if err != nil {
		t.Fatal(err)
	}
	edge, err := DecodeEdgeGroupRegistry(edgeFile)
	_ = edgeFile.Close()
	if err != nil {
		t.Fatal(err)
	}
	merged, err := MergeEdgeGroupRegistry(base, edge)
	if err != nil {
		t.Fatal(err)
	}
	byID := make(map[string]Component, len(merged.Components))
	for _, component := range merged.Components {
		byID[component.ID] = component
	}
	for _, group := range edge.Groups {
		count := 0
		var workerCanary HealthProbe
		for _, probe := range group.Worker.Health {
			if probe.Type != "public-route-http" {
				continue
			}
			count++
			workerCanary = probe
			if err := probe.validate(); err != nil {
				t.Fatalf("group %s public route canary is invalid: %v", group.ID, err)
			}
			if probe.Name != group.GroupID {
				t.Fatalf("group %s public route canary is not group-bound: %+v", group.ID, probe)
			}
		}
		if count != 1 {
			t.Fatalf("group %s must define exactly one generic public route canary, got %d", group.ID, count)
		}
		controlCount := 0
		authorityCount := 0
		for _, probe := range byID[group.Control.ID].Health {
			if probe.Type == "public-route-http" {
				controlCount++
				if !reflect.DeepEqual(probe, workerCanary) {
					t.Fatalf("group %s control canary did not derive exactly from worker data: got=%+v want=%+v", group.ID, probe, workerCanary)
				}
			}
			if probe.Type == "service-http" && probe.Name == group.Control.Workload.Name && probe.Path == "/v1/authority/groups/"+group.GroupID+"/readyz" {
				authorityCount++
			}
		}
		if controlCount != 1 {
			t.Fatalf("group %s control must inherit exactly one public route canary, got %d", group.ID, controlCount)
		}
		if authorityCount != 0 {
			t.Fatalf("group %s inactive control candidate must not gate LKG health on candidate authority readiness, got %d probes", group.ID, authorityCount)
		}
	}
}

func TestProductionGoAndWorkflowDoNotNameConfiguredGroups(t *testing.T) {
	edgeFile, err := os.Open("../../deploy/releases/edge-groups.json")
	if err != nil {
		t.Fatal(err)
	}
	edge, err := DecodeEdgeGroupRegistry(edgeFile)
	_ = edgeFile.Close()
	if err != nil {
		t.Fatal(err)
	}
	workflow, err := os.ReadFile("../../.github/workflows/ci.yml")
	if err != nil {
		t.Fatal(err)
	}
	for _, group := range edge.Groups {
		for _, forbidden := range []string{group.Control.ID, group.Worker.ID} {
			if strings.Contains(string(workflow), forbidden) {
				t.Fatalf("workflow contains configured group %q", forbidden)
			}
		}
	}
	for _, group := range edge.Groups {
		for _, component := range []Component{group.Control, group.Worker} {
			raw, readErr := os.ReadFile(filepath.Join("../..", component.ManifestPath))
			if readErr != nil {
				t.Fatalf("read %s shared manifest: %v", component.ID, readErr)
			}
			materialized, materializeErr := MaterializeManifestTemplate(raw, component.ManifestVariables)
			if materializeErr != nil {
				t.Fatalf("materialize %s: %v", component.ID, materializeErr)
			}
			identities, identityErr := ResourceSetIdentities(materialized)
			if identityErr != nil {
				t.Fatalf("decode %s identities: %v", component.ID, identityErr)
			}
			foundPrimary := false
			for _, identity := range identities {
				foundPrimary = foundPrimary || (identity.APIVersion == component.Workload.APIVersion && identity.Kind == component.Workload.Kind &&
					identity.Namespace == component.Workload.Namespace && identity.Name == component.Workload.Name)
			}
			if !foundPrimary {
				t.Fatalf("%s shared manifest omitted primary workload: %+v", component.ID, identities)
			}
			for _, other := range edge.Groups {
				if other.ID != group.ID && (strings.Contains(string(materialized), other.GroupID) ||
					strings.Contains(string(materialized), other.Control.Workload.Name) || strings.Contains(string(materialized), other.Worker.Workload.Name)) {
					t.Fatalf("%s materialized resources contain %s identity", component.ID, other.ID)
				}
			}
		}
	}
	for _, root := range []string{"../edge", "../edgecontrol", "../edgegroupfront"} {
		err := filepath.Walk(root, func(path string, info os.FileInfo, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if info.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			raw, readErr := os.ReadFile(path)
			if readErr != nil {
				return readErr
			}
			for _, group := range edge.Groups {
				if strings.Contains(string(raw), group.GroupID) {
					t.Fatalf("product Go file %s names configured group %q", path, group.GroupID)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestSharedEdgeWorkerManifestRollsOneGroupPerIntent(t *testing.T) {
	baseFile, err := os.Open("../../deploy/releases/components.json")
	if err != nil {
		t.Fatal(err)
	}
	base, err := DecodeRegistry(baseFile)
	_ = baseFile.Close()
	if err != nil {
		t.Fatal(err)
	}
	edgeFile, err := os.Open("../../deploy/releases/edge-groups.json")
	if err != nil {
		t.Fatal(err)
	}
	edge, err := DecodeEdgeGroupRegistry(edgeFile)
	_ = edgeFile.Close()
	if err != nil {
		t.Fatal(err)
	}
	registry, err := MergeEdgeGroupRegistry(base, edge)
	if err != nil {
		t.Fatal(err)
	}
	selected := edge.Groups[0].Worker
	plan, err := BuildPlan(registry, testSHA1, testSHA2, []string{selected.ManifestPath, selected.IntentPath})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Releases) != 1 || plan.Releases[0].ComponentID != selected.ID {
		t.Fatalf("shared manifest did not remain single-group: %+v", plan.Releases)
	}
}

func TestEdgeWorkerGuardianDeliveryValidatesProductionLKGIdentity(t *testing.T) {
	baseFile, err := os.Open("../../deploy/releases/components.json")
	if err != nil {
		t.Fatal(err)
	}
	base, err := DecodeRegistry(baseFile)
	closeErr := baseFile.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("decode base registry: %v close: %v", err, closeErr)
	}
	edgeFile, err := os.Open("../../deploy/releases/edge-groups.json")
	if err != nil {
		t.Fatal(err)
	}
	edge, err := DecodeEdgeGroupRegistry(edgeFile)
	closeErr = edgeFile.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("decode edge registry: %v close: %v", err, closeErr)
	}
	registry, err := MergeEdgeGroupRegistry(base, edge)
	if err != nil {
		t.Fatal(err)
	}
	checks := []struct {
		group, component, dependency string
	}{
		{"us", "edge-worker-us", "edge-control-us"},
		{"de", "edge-worker-de", "edge-control-de"},
	}
	for _, check := range checks {
		t.Run(check.group, func(t *testing.T) {
			var worker Component
			for _, group := range edge.Groups {
				if group.ID == check.group {
					worker = group.Worker
					break
				}
			}
			if worker.ID != check.component || worker.Delivery == nil || worker.Delivery.Writer != "guardian" ||
				worker.Delivery.Group != check.group || worker.Delivery.DependencyService != check.dependency {
				t.Fatalf("%s Edge Worker delivery is not Guardian-scoped: %+v", check.group, worker)
			}
			intentFile, err := os.Open("../../" + worker.IntentPath)
			if err != nil {
				t.Fatal(err)
			}
			intent, err := DecodeIntent(intentFile)
			closeErr := intentFile.Close()
			if err != nil || closeErr != nil {
				t.Fatalf("decode %s Worker intent: %v close: %v", check.group, err, closeErr)
			}
			if err := intent.Validate(); err != nil {
				t.Fatalf("%s Edge Worker intent is invalid: %v", check.group, err)
			}
			if intent.Component != check.component || !intent.ExpectedPreviousPresent ||
				intent.ExpectedPreviousConfigSHA != intent.ExpectedPreviousManifestSHA ||
				intent.ExpectedPreviousConfigSHA != intent.ExpectedPreviousOCIRevision {
				t.Fatalf("%s Edge Worker intent does not declare one immutable production predecessor: %+v", check.group, intent)
			}
			plan, err := BuildPlan(registry, testSHA1, testSHA2, []string{"deploy/releases/edge-groups.json", worker.IntentPath})
			if err != nil {
				t.Fatal(err)
			}
			prior := intent
			prior.Generation--
			superseded := SupersededIntents{}
			if intent.SupersedesFailedConfigSHA != "" {
				superseded[worker.ID] = map[string]Intent{intent.SupersedesFailedConfigSHA: prior}
			}
			bound, err := BindIntents(registry, plan, map[string]Intent{worker.ID: intent}, map[string]Intent{worker.ID: prior},
				map[string]string{worker.ID: intent.ExpectedPreviousConfigSHA}, superseded)
			if err != nil || len(bound.Releases) != 1 || bound.Releases[0].ComponentID != worker.ID || bound.Releases[0].Delivery == nil ||
				bound.Releases[0].Delivery.Writer != "guardian" {
				t.Fatalf("%s Edge Worker Guardian release expanded the planner: releases=%+v err=%v", check.group, bound.Releases, err)
			}
		})
	}
}
