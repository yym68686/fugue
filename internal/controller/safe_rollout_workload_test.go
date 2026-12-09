package controller

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"

	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
)

func TestSafeRolloutBindsVerifiedRevisionAndPreservesCanonicalIdentity(t *testing.T) {
	for _, scenario := range []string{"valid", "defaults", "kubernetes_serialization", "omitted_zero_delay", "omitted_nonzero_delay", "wrong_owner", "wrong_release", "wrong_uid", "wrong_selector", "extra_selector", "wrong_image", "wrong_key", "wrong_service_port", "missing_resource", "deleting", "replaced_between_reads", "generation_changed", "wrong_operation", "operation_finished"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			st, _, app, op := newSafeRolloutTestState(t)
			op, claimed, err := st.TryClaimPendingOperation(op.ID)
			testkit.Require(t, !(err != nil || !claimed), "claim", err)
			app.Spec.RuntimeID = "runtime"
			app.Spec.Env = map[string]string{"OPTIONAL_SETTING": "", "NORMAL_SETTING": "configured"}
			svc := &Service{Store: st, Renderer: runtime.Renderer{StrictDrain: runtime.DefaultStrictDrainConfig()}}
			app = svc.Renderer.PrepareApp(app)
			release, err := st.CreateAppRelease(model.AppRelease{ID: "candidate", TenantID: app.TenantID, AppID: app.ID, Role: model.AppReleaseRoleCandidate, Status: model.AppReleaseStatusCreating, RuntimeID: app.Spec.RuntimeID, ResolvedImageRef: app.Spec.Image, SpecSnapshot: cloneControllerAppSpec(&app.Spec)})
			mustNoErr(t, err)
			revision := safeRolloutCandidateRevision(release.ID)
			options := runtime.RenderOptions{StrictDrain: svc.Renderer.StrictDrain, Revision: revision}
			release.DeploymentName = runtime.RuntimeAppResourceNameWithOptions(app, options)
			release.ServiceName = runtime.RuntimeAppServiceNameWithOptions(app, options)
			release, err = st.UpdateAppRelease(release)
			mustNoErr(t, err)
			objects := svc.Renderer.BuildManagedAppRevisionChildObjects(app, runtime.SchedulingConstraints{}, nil, nil, revision)
			live := map[string]map[string]any{}
			for _, o := range objects {
				if o["kind"] == "Deployment" || o["kind"] == "Service" {
					obj := cloneKubeMap(o)
					m := objectMapField(obj, "metadata")
					m["uid"] = strings.ToLower(o["kind"].(string)) + "-uid"
					m["generation"] = float64(1)
					live[o["kind"].(string)] = obj
				}
			}
			dep, service := live["Deployment"], live["Service"]
			switch scenario {
			case "kubernetes_serialization":
				// A real API round trip omits empty lists and resource maps,
				// unlike the map-only fake used by the other scenarios.
				raw, err := json.Marshal(dep)
				mustNoErr(t, err)
				var typed appsv1.Deployment
				mustNoErr(t, json.Unmarshal(raw, &typed))
				raw, err = json.Marshal(typed)
				mustNoErr(t, err)
				dep = nil
				mustNoErr(t, json.Unmarshal(raw, &dep))
			case "omitted_zero_delay", "omitted_nonzero_delay":
				for _, obj := range objects {
					if obj["kind"] == "Deployment" {
						probe := objectMapField(mapSlice(nestedObjectValue(obj, "spec", "template", "spec", "containers"))[0], "readinessProbe")
						probe["initialDelaySeconds"] = 0
						if scenario == "omitted_nonzero_delay" {
							probe["initialDelaySeconds"] = 5
						}
					}
				}
				delete(objectMapField(mapSlice(nestedObjectValue(dep, "spec", "template", "spec", "containers"))[0], "readinessProbe"), "initialDelaySeconds")
			case "defaults":
				c := mapSlice(nestedObjectValue(dep, "spec", "template", "spec", "containers"))[0]
				c["terminationMessagePath"] = "/dev/termination-log"
				c["terminationMessagePolicy"] = "File"
				for _, p := range mapSlice(nestedObjectValue(service, "spec", "ports")) {
					p["protocol"] = "TCP"
				}
			case "wrong_owner":
				objectMapField(objectMapField(dep, "metadata"), "labels")[runtime.FugueLabelTenantID] = "other"
			case "wrong_release":
				objectMapField(objectMapField(service, "metadata"), "labels")[runtime.FugueLabelAppReleaseID] = "other"
			case "wrong_uid":
				objectMapField(dep, "metadata")["uid"] = ""
			case "wrong_selector":
				objectMapField(objectMapField(service, "spec"), "selector")[runtime.FugueLabelAppWorkload] = "canonical"
			case "extra_selector":
				objectMapField(objectMapField(service, "spec"), "selector")["extra"] = "unexpected"
			case "wrong_image":
				mapSlice(nestedObjectValue(dep, "spec", "template", "spec", "containers"))[0]["image"] = "registry.example/wrong:v2"
			case "wrong_key":
				objectMapField(objectMapField(dep, "metadata"), "annotations")[runtime.FugueAnnotationReleaseKey] = "other"
			case "wrong_service_port":
				mapSlice(nestedObjectValue(service, "spec", "ports"))[0]["targetPort"] = float64(9999)
			case "deleting":
				objectMapField(dep, "metadata")["deletionTimestamp"] = "2026-01-01T00:00:00Z"
			case "wrong_operation":
				op.AppID = "other"
			case "operation_finished":
				if _, err := st.FailOperation(op.ID, "synthetic cancellation"); err != nil {
					t.Fatal(err)
				}
			}
			reads := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet {
					t.Error("binding mutated Kubernetes")
					http.Error(w, "invalid", 400)
					return
				}
				reads++
				if scenario == "missing_resource" {
					http.NotFound(w, r)
					return
				}
				if reads == 3 {
					if scenario == "replaced_between_reads" {
						objectMapField(dep, "metadata")["uid"] = "replacement"
					}
					if scenario == "generation_changed" {
						objectMapField(dep, "metadata")["generation"] = float64(2)
					}
				}
				if strings.Contains(r.URL.Path, "/deployments/") {
					_ = json.NewEncoder(w).Encode(dep)
				} else {
					_ = json.NewEncoder(w).Encode(service)
				}
			}))
			defer server.Close()
			client := &kubeClient{baseURL: server.URL, client: server.Client()}
			state := &safeRolloutState{Enabled: true, CandidateApp: app, Candidate: release}
			err = svc.bindSafeRolloutWorkload(context.Background(), client, op, state, objects)
			valid := scenario == "kubernetes_serialization" || scenario == "valid" || scenario == "defaults" || scenario == "omitted_zero_delay"
			if !valid {
				testkit.Require(t, err != nil, "invalid binding accepted")
				stored, _ := st.GetAppRelease(app.TenantID, true, release.ID)
				testkit.Require(t, stored.RevisionWorkload == nil, "rejected identity was written")
				return
			}
			mustNoErr(t, err)
			binding := state.Candidate.RevisionWorkload
			testkit.Requiref(t, !(binding == nil || binding.OperationID != op.ID || binding.DeploymentUID != "deployment-uid" || binding.ServiceUID != "service-uid" || binding.BoundAt.IsZero()), "incomplete binding: %+v", binding)
			aligned := svc.safeRolloutApplyCanonicalStableFields(context.Background(), app, state.Candidate, "aligned")
			aligned, err = st.UpdateAppRelease(aligned)
			mustNoErr(t, err)
			testkit.Require(t, !(aligned.DeploymentName == binding.DeploymentName || !reflect.DeepEqual(aligned.RevisionWorkload, binding)), "canonical alignment rewrote immutable revision")
			changed := app
			changed.Spec = *cloneControllerAppSpec(&app.Spec)
			changed.Spec.Env = map[string]string{"CONFIG_VERSION": "new"}
			testkit.Require(t, !(!svc.safeRolloutBoundReleaseMatchesApp(app, aligned) || svc.safeRolloutBoundReleaseMatchesApp(changed, aligned)), "bound execution comparison did not distinguish configuration with the same image")
			// Starting a later operation must retain the previously verified
			// stable revision even if the business AppSpec has since changed.
			principal := model.Principal{TenantID: app.TenantID, ActorType: model.ActorTypeSystem, ActorID: "safe-rollout-controller"}
			baseline, err := svc.ensureSafeRolloutCanonicalStableBaseline(context.Background(), op, changed, principal)
			testkit.Require(t, !(err != nil || !reflect.DeepEqual(baseline, aligned)), "next baseline rewrote bound stable", err)
			mismatch := &safeRolloutState{Enabled: true, StableAlignmentAllowed: true, CandidateApp: changed, Candidate: aligned}
			if ok, err := svc.alignSafeRolloutPromotedStableRelease(context.Background(), op, mismatch); err == nil || ok {
				t.Fatal("promoted alignment accepted different intent")
			}
			aligned.Status = model.AppReleaseStatusServing
			aligned, err = st.UpdateAppRelease(aligned)
			mustNoErr(t, err)
			priorReads := reads
			if err := svc.reconcileServingReleaseCanonicalTargetIfReady(context.Background(), client, runtime.NamespaceForTenant(app.TenantID), changed); err != nil || reads != priorReads {
				t.Fatal("mismatched reconciler should retain target without probing canonical", err)
			}
			retained, err := st.GetAppRelease(app.TenantID, true, aligned.ID)
			testkit.Require(t, !(err != nil || !reflect.DeepEqual(retained, aligned)), "mismatched reconciliation changed release", err)
			changed.Spec.RuntimeID, changed.Spec.Image = "new-runtime", "registry.example/app:v3"
			preserved := svc.safeRolloutApplyCanonicalStableFields(context.Background(), changed, aligned, "reconcile")
			testkit.Require(t, !(preserved.SourceRef != aligned.SourceRef || preserved.ResolvedImageRef != aligned.ResolvedImageRef || preserved.RuntimeID != aligned.RuntimeID || !reflect.DeepEqual(preserved.SpecSnapshot, aligned.SpecSnapshot)), "canonical alignment overwrote bound executable intent")
			mustNoErr(t, svc.bindSafeRolloutWorkload(context.Background(), client, op, state, objects))
			state.Candidate = aligned
			mustNoErr(t, svc.verifyResumedSafeRolloutWorkload(context.Background(), client, op, state, objects))
			testkit.Require(t, state.Candidate.DeploymentName == aligned.DeploymentName, "resumed verification rewrote serving target")
			objectMapField(dep, "metadata")["uid"] = "replacement"
			if err := svc.verifyResumedSafeRolloutWorkload(context.Background(), client, op, state, objects); err == nil {
				t.Fatal("resumed verification accepted replacement UID")
			}
		})
	}
}

func TestRevisionAppliedFieldsPreservesEmptyListMembership(t *testing.T) {
	for _, tc := range []struct {
		name            string
		actual, desired any
		want            bool
	}{
		{"omitted empty list", nil, []any{}, true},
		{"empty list", []any{}, []any{}, true},
		{"omitted empty map", nil, map[string]any{}, true},
		{"missing populated map", nil, map[string]any{"memory": "64Mi"}, false},
		{"wrong map type", []any{}, map[string]any{}, false},
		{"wrong type", map[string]any{}, []any{}, false},
		{"injected member", []any{"unexpected"}, []any{}, false},
		{"missing member", nil, []any{"required"}, false},
		{"reordered members", []any{"b", "a"}, []any{"a", "b"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := revisionAppliedFieldsMatch("spec.template.spec.volumes", tc.actual, tc.desired); got != tc.want {
				t.Fatalf("match = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestRevisionIdentityEmptyLiteralEnvironmentDefault(t *testing.T) {
	cases := []struct {
		name            string
		actual, desired any
		match           bool
	}{
		{"omitted-empty", map[string]any{"name": "OPTIONAL_SETTING"}, map[string]any{"name": "OPTIONAL_SETTING", "value": ""}, true},
		{"injected-source", map[string]any{"name": "OPTIONAL_SETTING", "valueFrom": map[string]any{"secretKeyRef": map[string]any{"name": "injected", "key": "setting"}}}, map[string]any{"name": "OPTIONAL_SETTING", "value": ""}, false},
		{"missing-nonempty", map[string]any{"name": "OPTIONAL_SETTING"}, map[string]any{"name": "OPTIONAL_SETTING", "value": "configured"}, false},
		{"changed-literal", map[string]any{"name": "OPTIONAL_SETTING", "value": "changed"}, map[string]any{"name": "OPTIONAL_SETTING", "value": ""}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := revisionAppliedFieldsMatch("spec.template.spec.containers.env", tc.actual, tc.desired); got != tc.match {
				t.Fatalf("identity match=%t want %t", got, tc.match)
			}
		})
	}
	testkit.Require(t, !revisionAppliedFieldsMatch("spec.template.metadata.annotations", map[string]any{}, map[string]any{"arbitrary": ""}), "empty default allowance escaped EnvVar scope")
}
