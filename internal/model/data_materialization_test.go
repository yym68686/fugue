package model

import "testing"
import "fugue/internal/testkit"

func TestPlanAppDataMaterializationChecksDiskLocalityAndEgress(t *testing.T) {
	spec := AppDataMaterializationSpec{
		LocalityHint:      "same-region",
		RequiredFreeBytes: 20,
		EgressEstimate: &DataEgressEstimate{
			SourceRegion:        "us-east",
			TargetRegion:        "us-west",
			Bytes:               10,
			CrossRegion:         true,
			EstimatedMicroCents: 1,
		},
		Workspaces: []AppDataWorkspaceMaterialization{{
			Workspace:            "training",
			Version:              "v1",
			TargetPath:           "/data",
			LocalityHint:         "same-region",
			EstimatedEgressBytes: 10,
		}},
	}
	plan := PlanAppDataMaterialization(spec, 10)
	testkit.Requiref(t, !plan.DiskOK, "expected disk check to fail, got %+v", plan)
	testkit.Requiref(t, !(plan.RequiredBytes != 10 || plan.RequiredFreeBytes != 20 || plan.EstimatedEgressBytes != 10), "unexpected materialization byte plan: %+v", plan)
	testkit.Requiref(t, !(plan.LocalityHint != "same-region" || plan.EgressEstimate == nil || !plan.EgressEstimate.CrossRegion), "unexpected locality/egress plan: %+v", plan)
	if okPlan := PlanAppDataMaterialization(spec, 25); !okPlan.DiskOK {
		t.Fatalf("expected disk check to pass, got %+v", okPlan)
	}
}

func TestHuggingFaceBackendBestEffortResumeProfile(t *testing.T) {
	caps := DataBackendCapabilitiesForProvider(DataBackendProviderHuggingFace)
	testkit.Requiref(t, !(!caps.BestEffortResume || !caps.RangeDownload || caps.StrongResume || caps.S3Compatible), "unexpected Hugging Face resume capabilities: %+v", caps)
}
