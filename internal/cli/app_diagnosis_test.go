package cli

import (
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestSummarizeLatestPodStateIgnoresHistoricalFailuresAndInitImageMismatches(t *testing.T) {
	t.Parallel()

	inventory := &model.AppRuntimePodInventory{
		Groups: []model.AppRuntimePodGroup{
			{
				OwnerKind: "ReplicaSet",
				OwnerName: "demo-abc123",
				Pods: []model.ClusterPod{
					{
						Name:  "demo-ready",
						Phase: "Running",
						Ready: true,
						Containers: []model.ClusterPodContainer{
							{Name: "wait-postgres", Image: "docker.io/library/busybox:1.36", Ready: true, State: "running"},
							{Name: "demo", Image: "registry.pull.example/fugue-apps/demo:git-newcommit", Ready: true, State: "running"},
						},
					},
					{
						Name:  "demo-evicted",
						Phase: "Failed",
						Ready: false,
						Containers: []model.ClusterPodContainer{
							{Name: "demo", Image: "registry.pull.example/fugue-apps/demo:git-old", Ready: false, State: "terminated", Reason: "Evicted"},
						},
					},
				},
			},
		},
	}

	state := summarizeLatestPodState(inventory, "registry.pull.example/fugue-apps/demo:git-newcommit")
	testkit.Requiref(t, state.LivePods == 1, "expected only active pods to count as live, got %d", state.LivePods)
	testkit.Requiref(t, state.ReadyPods == 1, "expected one ready active pod, got %d", state.ReadyPods)
	testkit.Requiref(t, len(state.Issues) == 0, "expected no runtime issues for ready pod with helper init container, got %+v", state.Issues)
}

func TestDescribePodIssueReportsExpectedImageMismatchWhenNoContainerMatches(t *testing.T) {
	t.Parallel()

	pod := model.ClusterPod{
		Name:  "demo-pending",
		Phase: "Running",
		Ready: false,
		Containers: []model.ClusterPodContainer{
			{Name: "demo", Image: "registry.pull.example/fugue-apps/demo:git-old", Ready: false, State: "running"},
		},
	}

	issue := describePodIssue(pod, "registry.pull.example/fugue-apps/demo:git-newcommit")
	testkit.Require(t, issue != "", "expected image mismatch issue")
}

func TestDescribePodIssueAttributesImageMismatchToAppContainerNotDrainAgent(t *testing.T) {
	t.Parallel()

	pod := model.ClusterPod{
		Name:  "demo-ready",
		Phase: "Running",
		Ready: true,
		Containers: []model.ClusterPodContainer{
			{Name: "fugue-drain-agent", Image: "ghcr.io/example/drain-agent:current", Ready: true, State: "running"},
			{Name: "demo", Image: "registry.example/fugue-apps/demo:serving", Ready: true, State: "running"},
		},
	}

	issue := describePodIssue(pod, "registry.example/fugue-apps/demo:desired")
	testkit.Requiref(t, strings.Contains(issue, "container demo"), "expected mismatch to identify the app container, got %q", issue)
	testkit.Requiref(t, !strings.Contains(issue, "fugue-drain-agent"), "expected drain agent to be excluded from app-image comparison, got %q", issue)
}

func TestDescribePodIssueDoesNotCompareRuntimeImageIDToExpectedSpecImage(t *testing.T) {
	t.Parallel()

	pod := model.ClusterPod{
		Name:  "demo-ready",
		Phase: "Running",
		Ready: true,
		Containers: []model.ClusterPodContainer{
			{
				Name:    "demo",
				Image:   "registry.pull.example/fugue-apps/demo@sha256:expected",
				ImageID: "sha256:runtime-id",
				Ready:   true,
				State:   "running",
			},
		},
	}

	issue := describePodIssue(pod, "registry.pull.example/fugue-apps/demo@sha256:expected")
	testkit.Requiref(t, issue == "", "expected no issue when spec image matches and image_id differs, got %q", issue)
}

func TestDescribePodIssueIgnoresNonComparableRuntimeImageIDs(t *testing.T) {
	t.Parallel()

	for _, image := range []string{
		"sha256:runtime-id",
		"docker-pullable://registry.pull.example/fugue-apps/demo@sha256:expected",
		"containerd://runtime-id",
		"docker://runtime-id",
	} {
		pod := model.ClusterPod{
			Name:  "demo-ready",
			Phase: "Running",
			Ready: true,
			Containers: []model.ClusterPodContainer{
				{
					Name:  "demo",
					Image: image,
					Ready: true,
					State: "running",
				},
			},
		}

		issue := describePodIssue(pod, "registry.pull.example/fugue-apps/demo@sha256:expected")
		testkit.Requiref(t, issue == "", "expected no issue for non-comparable image %q, got %q", image, issue)
	}
}

func TestDescribePodIssueIgnoresCompletedInitLikeContainers(t *testing.T) {
	t.Parallel()

	pod := model.ClusterPod{
		Name:  "demo-ready",
		Phase: "Running",
		Ready: true,
		Containers: []model.ClusterPodContainer{
			{
				Name:   "wait-postgres",
				Image:  "busybox:1.36",
				State:  "terminated",
				Reason: "Completed",
			},
			{
				Name:  "demo",
				Image: "registry.pull.example/fugue-apps/demo:git-abc123",
				Ready: true,
				State: "running",
			},
		},
	}

	issue := describePodIssue(pod, "")
	testkit.Requiref(t, issue == "", "expected no issue for completed helper container in ready pod, got %q", issue)
}

func TestSummarizeAppBuildArtifactFallsBackToCurrentAppImageRefs(t *testing.T) {
	t.Parallel()

	managedRef := "registry.push.example/fugue-apps/demo:git-abc123"
	runtimeRef := "registry.pull.example/fugue-apps/demo:git-abc123"
	app := model.App{
		ID:   "app_123",
		Name: "demo",
		Source: &model.AppSource{
			Type:             model.AppSourceTypeGitHubPublic,
			ResolvedImageRef: managedRef,
		},
		Spec: model.AppSpec{Image: runtimeRef},
	}
	createdAt := time.Date(2026, 6, 12, 9, 45, 0, 0, time.UTC)
	operations := []model.Operation{
		{
			ID:        "op_deploy",
			AppID:     app.ID,
			Type:      model.OperationTypeDeploy,
			Status:    model.OperationStatusCompleted,
			CreatedAt: createdAt,
		},
	}
	images := &appImageInventoryResponse{
		Versions: []appImageVersion{
			{ImageRef: managedRef, RuntimeImageRef: runtimeRef, Status: "available", Current: true},
		},
	}
	pods := &model.AppRuntimePodInventory{
		Groups: []model.AppRuntimePodGroup{
			{
				OwnerKind: "ReplicaSet",
				OwnerName: "demo-abc123",
				Pods: []model.ClusterPod{
					{
						Name:  "demo-ready",
						Phase: "Running",
						Ready: true,
						Containers: []model.ClusterPodContainer{
							{Name: "demo", Image: runtimeRef, Ready: true, State: "running"},
						},
					},
				},
			},
		},
	}

	report, _, latestDeploy := summarizeAppBuildArtifact(app, operations, images, pods)
	testkit.Require(t, report != nil, "expected artifact report")
	testkit.Requiref(t, report.ManagedImageRef == managedRef, "expected managed image ref fallback %q, got %q", managedRef, report.ManagedImageRef)
	testkit.Requiref(t, report.RuntimeImageRef == runtimeRef, "expected runtime image ref fallback %q, got %q", runtimeRef, report.RuntimeImageRef)
	testkit.Requiref(t, !(report.RegistryImageStatus != "available" || !report.RegistryImageCurrent), "expected current available registry image, got status=%q current=%v", report.RegistryImageStatus, report.RegistryImageCurrent)
	testkit.Requiref(t, !(len(report.PodIssues) != 0 || report.ReadyPods != 1), "expected one ready pod with no issues, got ready=%d issues=%+v", report.ReadyPods, report.PodIssues)

	diagnosis := summarizeAppOverviewDiagnosis(app, nil, latestDeploy, nil, report)
	testkit.Requiref(t, diagnosis == nil, "expected healthy artifact summary to suppress overview diagnosis, got %+v", diagnosis)
}

func TestSummarizeAppOverviewDiagnosisIgnoresMissingInventoryWhenRuntimeReady(t *testing.T) {
	t.Parallel()

	latestDeploy := &model.Operation{ID: "op_deploy", Status: model.OperationStatusCompleted}
	report := &appBuildArtifactReport{
		BuildOperationID:        "op_import",
		BuildOperationStatus:    model.OperationStatusCompleted,
		LinkedDeployOperationID: latestDeploy.ID,
		LinkedDeployStatus:      latestDeploy.Status,
		ManagedImageRef:         "registry.example.com/fugue-apps/demo:upload-abc",
		RuntimeImageRef:         "registry.fugue.internal:5000/fugue-apps/demo:upload-abc",
		RegistryImageStatus:     "missing",
		ReadyPods:               1,
		LivePods:                1,
	}

	diagnosis := summarizeAppOverviewDiagnosis(model.App{}, nil, latestDeploy, nil, report)
	testkit.Requiref(t, diagnosis == nil, "expected ready runtime to suppress missing inventory diagnosis, got %+v", diagnosis)
	if category := statusCategoryFromReport(report); category != "" {
		t.Fatalf("expected project status category to be empty for ready runtime, got %q", category)
	}
	if summary := preferredBuildLogsSummary(buildLogsResponse{ArtifactSummary: report, Summary: "import build completed"}); summary != "import build completed" {
		t.Fatalf("expected build logs to keep normal summary for ready runtime, got %q", summary)
	}
}

func TestSummarizeAppOverviewDiagnosisWaitsForLinkedDeployBeforeImageMissing(t *testing.T) {
	t.Parallel()

	latestDeploy := &model.Operation{ID: "op_deploy", Status: model.OperationStatusPending}
	report := &appBuildArtifactReport{
		BuildOperationID:        "op_import",
		BuildOperationStatus:    model.OperationStatusCompleted,
		LinkedDeployOperationID: latestDeploy.ID,
		LinkedDeployStatus:      latestDeploy.Status,
		LinkedDeployMessage:     "waiting for deployment rollout",
		ManagedImageRef:         "registry.example.com/fugue-apps/demo:upload-abc",
		RuntimeImageRef:         "registry.fugue.internal:5000/fugue-apps/demo:upload-abc",
		RegistryImageStatus:     "missing",
	}

	diagnosis := summarizeAppOverviewDiagnosis(model.App{}, nil, latestDeploy, nil, report)
	testkit.Require(t, diagnosis != nil, "expected deploy progress diagnosis")
	testkit.Requiref(t, diagnosis.Category == "deploy-pending", "expected deploy-pending, got %+v", diagnosis)
	if category := statusCategoryFromReport(report); category != "" {
		t.Fatalf("expected project status to suppress image-missing while deploy is pending, got %q", category)
	}
}
