package controller

import (
	"context"
	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/runtime"
	"fugue/internal/store/storetest"
	"fugue/internal/testkit"
	"io"
	"log"
	"strings"
	"testing"
	"time"
)

func TestLegacyCanonicalIdentityRequiresExactOwnedRelease(t *testing.T) {
	for _, scenario := range []string{"exact", "different app spec", "no token", "duplicate", "indirect", "different token", "wrong owner", "wrong tenant", "wrong template key"} {
		t.Run(scenario, func(t *testing.T) {
			svc := &Service{}
			app := managedAppLiveGuardTestApp(nil)
			managed, live, key := legacyIdentityFixture(t, svc, app)
			switch scenario {
			case "different app spec":
				app.Spec.Env["MODE"] = "changed"
			case "no token":
				live.Spec.Template.Spec.Containers[0].Env = nil
			case "duplicate":
				env := live.Spec.Template.Spec.Containers[0].Env
				live.Spec.Template.Spec.Containers[0].Env = append(env, env[len(env)-1])
			case "indirect":
				env := live.Spec.Template.Spec.Containers[0].Env
				env[len(env)-1].ValueFrom = map[string]any{"secretKeyRef": map[string]string{"name": "fixture"}}
			case "different token":
				env := live.Spec.Template.Spec.Containers[0].Env
				env[len(env)-1].Value = "wrong"
			case "wrong owner":
				live.Metadata.OwnerReferences[0].UID = "another-managed-app"
			case "wrong tenant":
				live.Spec.Template.Metadata.Labels[runtime.FugueLabelTenantID] = "another-tenant"
			case "wrong template key":
				live.Spec.Template.Metadata.Annotations[runtime.FugueAnnotationReleaseKey] = "unverified"
			}
			testkit.Equal(t, svc.matchesLegacyCanonicalRelease(app, live, managed.Metadata.UID, key, managed.Spec.Scheduling), (scenario == "exact"))
			if _, exists := app.Spec.Env["FUGUE_TOKEN"]; exists {
				t.Fatal("legacy token escaped into application state")
			}
		})
	}
}

func TestManagedAppLiveGuardLegacyIdentityDefaultRollout(t *testing.T) {
	const node = "ready-node"
	for _, tc := range []struct {
		name, nodeSelector, wantError         string
		noImageChange, noEndpoint, wrongOwner bool
	}{
		{name: "same node image update", nodeSelector: node},
		{name: "no node pin", wantError: "no validated current-node placement"},
		{name: "wrong node pin", nodeSelector: "other-node", wantError: "not pinned to the single current ready node"},
		{name: "no ready endpoint", nodeSelector: node, noEndpoint: true, wantError: "no ready endpoint"},
		{name: "wrong owner", nodeSelector: node, wrongOwner: true, wantError: "matches neither current snapshot"},
		{name: "no rollout intent", noImageChange: true, wantError: "no validated online rollout plan"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := &Service{}
			current := managedAppLiveGuardTestApp(&model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, StorageClassName: model.AppStorageClassFugueLocalRWO, Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"}}})
			desired := current
			opType := model.OperationTypeDeploy
			if tc.noImageChange {
				opType = "" // background reconciliation is not permission to restart
			} else {
				desired.Spec.Image = "registry.example/live-guard:v2"
			}
			managed, live, _ := legacyIdentityFixture(t, svc, current)
			if tc.wrongOwner {
				live.Metadata.OwnerReferences[0].UID = "different-owner"
			}
			var scheduling runtime.SchedulingConstraints
			if tc.nodeSelector != "" {
				scheduling.NodeSelector = map[string]string{kubeHostnameLabelKey: tc.nodeSelector}
			}
			pod := kubePod{Spec: kubePodSpec{NodeName: node}}
			pod.Status.Phase = "Running"
			pod.Status.Conditions = []kubePodCondition{{Type: "Ready", Status: "True"}}
			writes := 0
			client := managedAppLiveGuardClientWithPods(t, managed, live, true, !tc.noEndpoint, []kubePod{pod}, &writes)
			prepared, err := svc.prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, desired, opType, scheduling)
			testkit.Requiref(t, writes == 0, "rollout preflight wrote %d Kubernetes objects", writes)
			if tc.wantError != "" {
				testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), tc.wantError)), "want %q, got %v", tc.wantError, err)
				return
			}
			mustNoErr(t, err)
			testkit.Require(t, !(prepared.Spec.RolloutIntent != model.AppRolloutIntentOnlineImageUpdate || prepared.Spec.Image != desired.Spec.Image || !zeroDowntimeDeploymentStrategyIsSafe(svc.zeroDowntimeManagedAppDeployment(prepared, scheduling))), "legacy predecessor was not prepared for a safe online image update")
			if _, exists := svc.Renderer.PrepareApp(prepared).Spec.Env["FUGUE_TOKEN"]; exists {
				t.Fatal("legacy token escaped into the replacement")
			}
		})
	}
}

func TestManagedAppLiveGuardLegacyIdentitySafeHandoffRequiresPromotion(t *testing.T) {
	for _, tc := range []struct {
		name                              string
		currentSafe, desiredSafe, handoff bool
	}{{name: "safe", currentSafe: true, desiredSafe: true}, {name: "enabling safe", desiredSafe: true}, {name: "disabling safe", currentSafe: true}, {name: "handoff marker", handoff: true}} {
		t.Run(tc.name, func(t *testing.T) {
			svc := &Service{}
			safe := &model.AppContinuityPolicy{ZeroDowntime: &model.AppZeroDowntimePolicy{Enabled: true, Mode: model.AppZeroDowntimeModeSafe, Strategy: model.AppZeroDowntimeStrategyStableCandidate}}
			current := managedAppLiveGuardTestApp(nil)
			desired := current
			desired.Spec.Image = "registry.example/live-guard:v2"
			if tc.currentSafe {
				current.Spec.Continuity = safe
			}
			if tc.desiredSafe {
				desired.Spec.Continuity = safe
			}
			managed, live, _ := legacyIdentityFixture(t, svc, current)
			if tc.handoff {
				live.Metadata.Annotations[safeCanonicalHandoffAnnotation] = "{}"
			}
			client := managedAppLiveGuardClient(t, managed, live, true, true, nil)
			_, err := svc.prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, desired, model.OperationTypeDeploy, managed.Spec.Scheduling)
			testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "awaits a promoted independent release")), "direct canonical replacement must stay blocked, got %v", err)
		})
	}
}

func legacyIdentityFixture(t *testing.T, svc *Service, app model.App) (runtime.ManagedAppObject, kubeDeployment, string) {
	t.Helper()
	const fakeToken = "test-only-legacy-platform-field"
	managed := managedAppLiveGuardObject(t, app, runtime.SchedulingConstraints{})
	managed.Metadata.UID = "managed-app-uid"
	prepared := svc.Renderer.PrepareApp(app)
	live, found := svc.expectedManagedAppDeployment(prepared, managed.Spec.Scheduling)
	testkit.Require(t, found, "fixture Deployment missing")
	prepared.Spec.Env["FUGUE_TOKEN"] = fakeToken
	key := svc.Renderer.ManagedAppReleaseKey(prepared, managed.Spec.Scheduling)
	live.Metadata.UID = "serving-deployment-uid"
	live.Metadata.OwnerReferences = []runtime.OwnerReference{*runtime.ManagedAppOwnerReference(managed)}
	live.Metadata.Annotations[runtime.FugueAnnotationReleaseKey] = key
	live.Spec.Template.Metadata.Annotations[runtime.FugueAnnotationReleaseKey] = key
	container := &live.Spec.Template.Spec.Containers[0]
	container.Env = append(container.Env, kubeContainerEnvVar{Name: "FUGUE_TOKEN", Value: fakeToken})
	managedAppLiveGuardMarkReady(&live, 1)
	managed.Status.CurrentReleaseKey = key
	managed.Status.ObservedGeneration = managed.Metadata.Generation
	managed.Status.CurrentReleaseStartedAt = time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
	managed.Status.CurrentReleaseReadyAt = time.Now().Add(-time.Minute).UTC().Format(time.RFC3339)
	return managed, live, key
}

func TestPrepareSafeZeroDowntimeRolloutCreatesCandidateForLegacyBaseline(t *testing.T) {
	for _, tc := range []struct {
		name          string
		legacy        bool
		promoted      bool
		wantCandidate bool
	}{
		{name: "legacy_baseline_awaits_promotion", legacy: true, wantCandidate: true},
		{name: "legacy_already_promoted", legacy: true, promoted: true, wantCandidate: false},
		{name: "non_legacy_unchanged", legacy: false, wantCandidate: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, app, candidate := newSafeRolloutTestApps(t)
			svc := &Service{
				Store:    st,
				Renderer: runtime.Renderer{},
				Config:   config.ControllerConfig{KubectlApply: true},
				Logger:   log.New(io.Discard, "", 0),
			}
			var managed runtime.ManagedAppObject
			var live kubeDeployment
			if tc.legacy {
				managed, live, _ = legacyIdentityFixture(t, svc, app)
			} else {
				managed = managedAppLiveGuardObject(t, app, runtime.SchedulingConstraints{})
				managed.Metadata.UID = "managed-app-uid"
				prepared := svc.Renderer.PrepareApp(app)
				var found bool
				live, found = svc.expectedManagedAppDeployment(prepared, managed.Spec.Scheduling)
				testkit.Require(t, found, "fixture Deployment missing")
				key := svc.Renderer.ManagedAppReleaseKey(prepared, managed.Spec.Scheduling)
				live.Metadata.UID = "live-deployment-uid"
				live.Metadata.OwnerReferences = []runtime.OwnerReference{*runtime.ManagedAppOwnerReference(managed)}
				live.Metadata.Annotations[runtime.FugueAnnotationReleaseKey] = key
				live.Spec.Template.Metadata.Annotations[runtime.FugueAnnotationReleaseKey] = key
				managedAppLiveGuardMarkReady(&live, 1)
			}
			client := managedAppLiveGuardClientWithPods(t, managed, live, true, true, nil, nil)
			svc.newKubeClient = func(string) (*kubeClient, error) { return client, nil }
			if tc.promoted {
				now := time.Now().UTC()
				priorOp := testkit.Must(st.CreateOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: cloneControllerAppSpec(&app.Spec), ExecutionMode: model.ExecutionModeManaged}))(t)
				claimed, ok, err := queuetest.Start(st.OperationQueue(), priorOp)
				testkit.Requiref(t, err == nil && ok, "claim prior operation: %v", err)
				depName := runtime.RuntimeAppResourceName(app) + "-rev-ind"
				svcName := runtime.RuntimeAppServiceName(app) + "-rev-ind"
				rel := testkit.Must(st.CreateAppRelease(model.AppRelease{
					ID:               "rel-promoted-ind",
					TenantID:         app.TenantID,
					AppID:            app.ID,
					RuntimeID:        app.Spec.RuntimeID,
					ResolvedImageRef: app.Spec.Image,
					Role:             model.AppReleaseRoleCandidate,
					Status:           model.AppReleaseStatusCreating,
					DeploymentName:   depName,
					ServiceName:      svcName,
					SpecSnapshot:     cloneControllerAppSpec(&app.Spec),
				}))(t)
				bound := testkit.Must(st.BindAppReleaseWorkload(context.Background(), rel, model.AppReleaseWorkload{
					OperationID:          claimed.ID,
					Namespace:            runtime.NamespaceForTenant(app.TenantID),
					DeploymentName:       depName,
					DeploymentUID:        "rev-ind-uid",
					DeploymentGeneration: 1,
					ServiceName:          svcName,
					ServiceUID:           "rev-ind-svc-uid",
					ReleaseKey:           "rev-ind-key",
					RuntimeID:            app.Spec.RuntimeID,
					ImageRef:             app.Spec.Image,
				}))(t)
				bound.Role = model.AppReleaseRoleStable
				bound.Status = model.AppReleaseStatusServing
				bound.PromotedAt = &now
				rel = testkit.Must(st.UpdateAppRelease(bound))(t)
				testkit.NoErr(t, testkit.Err(storetest.Complete(st, claimed.ID, "", "fixture complete")))
				testkit.NoErr(t, testkit.Err(storetest.SetTraffic(st, model.AppTrafficPolicy{TenantID: app.TenantID, AppID: app.ID, Mode: model.AppTrafficModeSingle, StableReleaseID: rel.ID, StableWeight: 100})))
			}
			op := queuetest.MustStart(t, st.OperationQueue(), queueSafeRolloutTestAttempt(t, st, app, candidate))
			state, err := svc.prepareSafeZeroDowntimeRollout(context.Background(), op, app, app)
			mustNoErr(t, err)
			if tc.wantCandidate {
				if state == nil || !state.Enabled || state.Candidate.ID == "" {
					t.Fatalf("expected candidate rollout state for legacy baseline, got %#v", state)
				}
			} else if state != nil {
				t.Fatalf("expected nil safe rollout state, got %#v", state)
			}
		})
	}
}
