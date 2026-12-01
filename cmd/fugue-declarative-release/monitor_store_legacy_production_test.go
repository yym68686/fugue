package main

import (
	"os"
	"testing"

	"fugue/internal/declarativerelease"
)

func TestAPIGuardianHandoffDeclaresValidProductionLKGIdentity(t *testing.T) {
	t.Chdir("../..")
	registry, err := loadProductionRegistry("deploy/releases/components.json")
	if err != nil {
		t.Fatal(err)
	}
	var api declarativerelease.Component
	for _, component := range registry.Components {
		if component.ID == "api" {
			api = component
			break
		}
	}
	if api.ID == "" {
		t.Fatal("API component is absent from the production registry")
	}
	if api.Delivery == nil || api.Delivery.Writer != "guardian" || api.Delivery.Group != "global" || api.Delivery.DependencyService != "fugue-fugue" {
		t.Fatalf("API Guardian delivery is not exact: %+v", api.Delivery)
	}
	intentFile, err := os.Open(api.IntentPath)
	if err != nil {
		t.Fatal(err)
	}
	intent, decodeErr := declarativerelease.DecodeIntent(intentFile)
	closeErr := intentFile.Close()
	if decodeErr != nil || closeErr != nil {
		t.Fatalf("decode API intent: %v close: %v", decodeErr, closeErr)
	}
	assertProductionLKGIntent(t, intent, "api")
}

func TestControllerIntentDeclaresValidProductionLKGIdentity(t *testing.T) {
	t.Chdir("../..")
	file, err := os.Open("deploy/releases/controller/intent.json")
	if err != nil {
		t.Fatal(err)
	}
	intent, decodeErr := declarativerelease.DecodeIntent(file)
	closeErr := file.Close()
	if decodeErr != nil || closeErr != nil {
		t.Fatalf("decode controller intent: %v close: %v", decodeErr, closeErr)
	}
	assertProductionLKGIntent(t, intent, "controller")
}

func TestReleaseGuardianIntentDeclaresValidProductionLKGIdentity(t *testing.T) {
	t.Chdir("../..")
	file, err := os.Open("deploy/releases/guardian/intent.json")
	if err != nil {
		t.Fatal(err)
	}
	intent, decodeErr := declarativerelease.DecodeIntent(file)
	closeErr := file.Close()
	if decodeErr != nil || closeErr != nil {
		t.Fatalf("decode release Guardian intent: %v close: %v", decodeErr, closeErr)
	}
	assertProductionLKGIntent(t, intent, "release-guardian")
}

func assertProductionLKGIntent(t *testing.T, intent declarativerelease.Intent, component string) {
	t.Helper()
	if err := intent.Validate(); err != nil {
		t.Fatalf("%s production intent is invalid: %v", component, err)
	}
	if intent.Component != component || !intent.ExpectedPreviousPresent ||
		intent.ExpectedPreviousConfigSHA != intent.ExpectedPreviousManifestSHA ||
		intent.ExpectedPreviousConfigSHA != intent.ExpectedPreviousOCIRevision {
		t.Fatalf("%s intent does not declare one immutable production predecessor: %+v", component, intent)
	}
}
