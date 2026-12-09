package apispec

import (
	"context"
	"encoding/json"
	"os/exec"
	"reflect"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"

	"fugue/internal/testkit"
	"github.com/getkin/kin-openapi/openapi3"
)

func TestRequestExplainContractCoversAllResponseFields(t *testing.T) {
	loader := openapi3.NewLoader()
	doc, err := loader.LoadFromData(YAML())
	testkit.NoErr(t, err)
	schema := doc.Components.Schemas["RequestExplainResponse"].Value
	responseType := reflect.TypeOf(model.RequestExplainResponse{})
	for i := 0; i < responseType.NumField(); i++ {
		name := strings.Split(responseType.Field(i).Tag.Get("json"), ",")[0]
		testkit.Checkf(t, !(name != "" && name != "-" && schema.Properties[name] == nil), "request explain response field %s is not declared in its strict schema", name)
	}
	response := model.RequestExplainResponse{
		RequestID: "edge_abcd_1234", FailurePlane: "control_plane_observability",
		OriginEndpointConnectMS: 12, SecretSafe: true, GeneratedAt: time.Now().UTC(),
	}
	encoded, err := json.Marshal(response)
	testkit.NoErr(t, err)
	var value any
	testkit.NoErr(t, json.Unmarshal(encoded, &value))
	if err := schema.VisitJSON(value); err != nil {
		t.Fatalf("actual request explain response violates OpenAPI: %v", err)
	}
}

func TestNodeUpdateTaskCreationDeclaresInputAdmissionConflict(t *testing.T) {
	loader := openapi3.NewLoader()
	doc, err := loader.LoadFromData(YAML())
	testkit.NoErr(t, err)
	op := doc.Paths.Find("/v1/node-update-tasks").Post
	testkit.Require(t, !(op == nil || op.OperationID != "createNodeUpdateTask" || op.Responses.Status(409) == nil), "task create input-admission conflict is undocumented")
	for _, term := range []string{"signed dependency closure", "In PostgreSQL, cold inputs may be queued", "full-readback pins", "global verified ReleaseSet selector", "without", "never restores", "Maintenance tasks"} {
		testkit.Checkf(t, strings.Contains(op.Description, term), "task create admission contract omits %q", term)
	}
}

func TestAdminCompilerInputUnavailableProofHasErrorOnlyResponse(t *testing.T) {
	loader := openapi3.NewLoader()
	doc, err := loader.LoadFromData(YAML())
	testkit.NoErr(t, err)
	op := doc.Paths.Find("/v1/admin/artifacts/{artifact_id}/compiler-input").Get
	testkit.Require(t, !(op == nil || op.OperationID != "getPlatformArtifactCompilerInput" || op.Responses.Status(503) == nil), "complete input proof unavailability is undocumented")
	schema := op.Responses.Status(503).Value.Content["application/json"].Schema.Value
	if err := schema.VisitJSON(map[string]any{"error": "compiler input dependency proof unavailable"}); err != nil {
		t.Fatal("actual unavailable response violates contract", err)
	}
	if err := schema.VisitJSON(map[string]any{"error": "unavailable", "runtime_snapshot": map[string]any{}}); err == nil {
		t.Fatal("unavailable response schema permits input disclosure")
	}
}

func TestGeneratedArtifactsAreUpToDate(t *testing.T) {
	cmd := exec.Command(
		"go", "run", "../../cmd/fugue-openapi-gen",
		"-spec", "../../openapi/openapi.yaml",
		"-routes-out", "../api/routes_gen.go",
		"-spec-out", "./spec_gen.go",
		"-cli-client-out", "../cli/client_openapi_gen.go",
		"-check",
	)
	output, err := cmd.CombinedOutput()
	testkit.NoErrf(t, err, "generated OpenAPI artifacts are stale: %v\n%s", err, output)
}

func TestEmbeddedSpecIsValid(t *testing.T) {
	testkit.Require(t, json.Valid(JSON()), "embedded OpenAPI JSON is invalid")

	loader := openapi3.NewLoader()
	doc, err := loader.LoadFromData(YAML())
	testkit.NoErrf(t, err, "load embedded OpenAPI YAML: %v", err)
	if err := doc.Validate(context.Background()); err != nil {
		t.Fatalf("validate embedded OpenAPI YAML: %v", err)
	}

	wantRoutes := 0
	for _, pathItem := range doc.Paths.Map() {
		wantRoutes += len(pathItem.Operations())
	}
	if got := len(Routes()); got != wantRoutes {
		t.Fatalf("expected %d generated routes, got %d", wantRoutes, got)
	}
}

func TestImageCacheManifestGraphFailureEvidenceContract(t *testing.T) {
	loader := openapi3.NewLoader()
	doc, err := loader.LoadFromData(YAML())
	testkit.NoErrf(t, err, "load embedded OpenAPI YAML: %v", err)
	manifestRef := doc.Components.Schemas["ImageCacheManifest"]
	testkit.Require(t, !(manifestRef == nil || manifestRef.Value == nil), "missing ImageCacheManifest schema")
	statusRef := manifestRef.Value.Properties["graph_status"]
	testkit.Require(t, !(statusRef == nil || statusRef.Value == nil), "ImageCacheManifest.graph_status must be documented")
	wantStatus := map[any]bool{"complete": false, "incomplete": false}
	for _, value := range statusRef.Value.Enum {
		if _, ok := wantStatus[value]; ok {
			wantStatus[value] = true
		}
	}
	for value, found := range wantStatus {
		testkit.Checkf(t, found, "ImageCacheManifest.graph_status is missing enum value %q", value)
	}
	reasonRef := manifestRef.Value.Properties["graph_failure_reason"]
	testkit.Requiref(t, !(reasonRef == nil || reasonRef.Ref != "#/components/schemas/ImageMeasurementReason"), "ImageCacheManifest.graph_failure_reason must reuse ImageMeasurementReason, got %#v", reasonRef)
}

func TestStreamingOperationsDeclareEveryHandlerParameter(t *testing.T) {
	loader := openapi3.NewLoader()
	doc, err := loader.LoadFromData(YAML())
	testkit.NoErrf(t, err, "load embedded OpenAPI YAML: %v", err)

	tests := map[string][]string{
		"/v1/apps/{id}/build-logs/stream": {
			"path:id", "query:operation_id", "query:tail_lines", "query:follow", "query:cursor", "header:Last-Event-ID",
		},
		"/v1/apps/{id}/runtime-logs/stream": {
			"path:id", "query:component", "query:pod", "query:tail_lines", "query:previous", "query:follow", "query:cursor", "header:Last-Event-ID",
		},
		"/v1/apps/{id}/observability/requests/stream": {
			"path:id", "query:since", "query:until", "query:limit", "query:trace_id", "query:request_id", "query:status_class", "query:status_code", "query:slow", "query:errors", "query:follow", "header:Last-Event-ID",
		},
	}

	for path, expected := range tests {
		pathItem := doc.Paths.Find(path)
		testkit.Requiref(t, !(pathItem == nil || pathItem.Get == nil), "missing GET operation for %s", path)
		actual := make(map[string]bool, len(pathItem.Get.Parameters))
		for _, parameterRef := range pathItem.Get.Parameters {
			testkit.Requiref(t, !(parameterRef == nil || parameterRef.Value == nil), "unresolved parameter in %s", path)
			parameter := parameterRef.Value
			actual[parameter.In+":"+parameter.Name] = true
		}
		for _, key := range expected {
			testkit.Checkf(t, actual[key], "%s does not declare %s", path, key)
		}
	}
}

func TestEdgeTLSAskAndSourceArchiveContracts(t *testing.T) {
	loader := openapi3.NewLoader()
	doc, err := loader.LoadFromData(YAML())
	testkit.NoErrf(t, err, "load embedded OpenAPI YAML: %v", err)

	edgeTLSAsk := doc.Paths.Find("/v1/edge/tls/ask")
	testkit.Require(t, !(edgeTLSAsk == nil || edgeTLSAsk.Get == nil), "missing GET /v1/edge/tls/ask operation")
	domain := edgeTLSAsk.Get.Parameters.GetByInAndName("query", "domain")
	testkit.Require(t, !(domain == nil || !domain.Required), "edge TLS ask domain query parameter must be required")
	edgeSuccess := edgeTLSAsk.Get.Responses.Value("200")
	testkit.Require(t, !(edgeSuccess == nil || edgeSuccess.Value == nil || edgeSuccess.Value.Content.Get("text/plain") == nil), "edge TLS ask 200 response must declare text/plain")
	for _, status := range []string{"400", "403", "404", "500", "502"} {
		response := edgeTLSAsk.Get.Responses.Value(status)
		testkit.Checkf(t, !(response == nil || response.Value == nil || response.Value.Content.Get("application/json") == nil), "edge TLS ask %s response must declare JSON ErrorResponse content", status)
	}

	archive := doc.Paths.Find("/v1/source-uploads/{id}/archive")
	testkit.Require(t, !(archive == nil || archive.Get == nil), "missing GET /v1/source-uploads/{id}/archive operation")
	archiveSuccess := archive.Get.Responses.Value("200")
	testkit.Require(t, !(archiveSuccess == nil || archiveSuccess.Value == nil), "missing source upload archive 200 response")
	testkit.Require(t, archiveSuccess.Value.Content.Get("application/octet-stream") != nil, "source upload archive must declare application/octet-stream")
	for _, header := range []string{"Content-Length", "Content-Disposition"} {
		if ref := archiveSuccess.Value.Headers[header]; ref == nil || ref.Value == nil {
			t.Errorf("source upload archive must declare %s", header)
		}
	}
}

func TestAutomationPolicyContracts(t *testing.T) {
	loader := openapi3.NewLoader()
	doc, err := loader.LoadFromData(YAML())
	testkit.NoErrf(t, err, "load embedded OpenAPI YAML: %v", err)

	list := doc.Paths.Find("/v1/admin/automations")
	testkit.Require(t, !(list == nil || list.Get == nil), "missing GET /v1/admin/automations operation")
	testkit.Requiref(t, list.Get.OperationID == "listAutomationPolicies", "unexpected automation list operation id %q", list.Get.OperationID)
	if list.Get.Extensions["x-fugue-handler"] != "handleListAutomationPolicies" {
		t.Fatalf("unexpected automation list handler %v", list.Get.Extensions["x-fugue-handler"])
	}
	testkit.Require(t, !(list.Get.Security == nil || len(*list.Get.Security) != 1), "automation list must require BearerAuth")
	if _, ok := (*list.Get.Security)[0]["BearerAuth"]; !ok {
		t.Fatal("automation list must require BearerAuth")
	}
	listResponse := list.Get.Responses.Value("200")
	testkit.Require(t, !(listResponse == nil || listResponse.Value == nil ||
		listResponse.Value.Content.Get("application/json") == nil ||
		listResponse.Value.Content.Get("application/json").Schema == nil ||
		listResponse.Value.Content.Get("application/json").Schema.Ref != "#/components/schemas/AutomationPolicyListResponse"), "automation list must return AutomationPolicyListResponse")

	show := doc.Paths.Find("/v1/admin/automations/{policy_id}")
	testkit.Require(t, !(show == nil || show.Get == nil), "missing GET /v1/admin/automations/{policy_id} operation")
	if show.Get.OperationID != "getAutomationPolicy" ||
		show.Get.Extensions["x-fugue-handler"] != "handleGetAutomationPolicy" {
		t.Fatalf("unexpected automation show operation: id=%q handler=%v", show.Get.OperationID, show.Get.Extensions["x-fugue-handler"])
	}
	policyID := show.Get.Parameters.GetByInAndName("path", "policy_id")
	testkit.Require(t, !(policyID == nil || !policyID.Required), "automation policy_id path parameter must be required")
	showResponse := show.Get.Responses.Value("200")
	testkit.Require(t, !(showResponse == nil || showResponse.Value == nil ||
		showResponse.Value.Content.Get("application/json") == nil ||
		showResponse.Value.Content.Get("application/json").Schema == nil ||
		showResponse.Value.Content.Get("application/json").Schema.Ref != "#/components/schemas/AutomationPolicyResponse"), "automation show must return AutomationPolicyResponse")

	userList := doc.Paths.Find("/v1/automations")
	testkit.Require(t, !(userList == nil || userList.Get == nil || userList.Post == nil), "missing tenant automation list/create operations")
	testkit.Requiref(t, !(userList.Get.OperationID != "listUserAutomationPolicies" ||
		userList.Post.OperationID != "createUserAutomationPolicy"), "unexpected tenant automation operations: get=%q post=%q", userList.Get.OperationID, userList.Post.OperationID)
	testkit.Require(t, !(userList.Post.RequestBody == nil || userList.Post.RequestBody.Value == nil ||
		userList.Post.RequestBody.Value.Required != true ||
		userList.Post.RequestBody.Value.Content.Get("application/json").Schema.Ref != "#/components/schemas/CreateAutomationPolicyRequest"), "automation create must require CreateAutomationPolicyRequest")
	userItem := doc.Paths.Find("/v1/automations/{policy_id}")
	testkit.Require(t, !(userItem == nil || userItem.Get == nil || userItem.Put == nil || userItem.Delete == nil), "missing tenant automation lifecycle operations")
	testkit.Requiref(t, !(userItem.Put.OperationID != "updateUserAutomationPolicy" ||
		userItem.Delete.OperationID != "deleteUserAutomationPolicy"), "unexpected tenant automation lifecycle operation IDs: put=%q delete=%q", userItem.Put.OperationID, userItem.Delete.OperationID)
	expectedGeneration := userItem.Delete.Parameters.GetByInAndName("query", "expected_generation")
	testkit.Require(t, !(expectedGeneration == nil || !expectedGeneration.Required), "automation delete must require expected_generation")
	if _, ok := doc.Components.Schemas["AutomationRequestMetricSelector"]; !ok {
		t.Fatal("missing typed automation request metric selector schema")
	}

	replay := doc.Paths.Find("/v1/admin/automation-evaluations")
	testkit.Require(t, !(replay == nil || replay.Post == nil), "missing POST /v1/admin/automation-evaluations operation")
	if replay.Post.OperationID != "evaluateAutomationPolicyReplay" ||
		replay.Post.Extensions["x-fugue-handler"] != "handleEvaluateAutomationPolicyReplay" {
		t.Fatalf(
			"unexpected automation replay operation: id=%q handler=%v",
			replay.Post.OperationID,
			replay.Post.Extensions["x-fugue-handler"],
		)
	}
	testkit.Require(t, !(replay.Post.RequestBody == nil || replay.Post.RequestBody.Value == nil ||
		!replay.Post.RequestBody.Value.Required ||
		replay.Post.RequestBody.Value.Content.Get("application/json") == nil ||
		replay.Post.RequestBody.Value.Content.Get("application/json").Schema.Ref != "#/components/schemas/EvaluateAutomationPolicyRequest"), "automation replay must require EvaluateAutomationPolicyRequest")
	replayResponse := replay.Post.Responses.Value("200")
	testkit.Require(t, !(replayResponse == nil || replayResponse.Value == nil ||
		replayResponse.Value.Content.Get("application/json") == nil ||
		replayResponse.Value.Content.Get("application/json").Schema.Ref != "#/components/schemas/AutomationEvaluationResponse"), "automation replay must return AutomationEvaluationResponse")

	intentList := doc.Paths.Find("/v1/automation-intents")
	testkit.Require(t, !(intentList == nil || intentList.Get == nil), "missing GET /v1/automation-intents operation")
	testkit.Require(t, !(intentList.Post != nil || intentList.Put != nil || intentList.Patch != nil || intentList.Delete != nil), "automation intent collection must be read-only")
	if intentList.Get.OperationID != "listAutomationActionIntents" ||
		intentList.Get.Extensions["x-fugue-handler"] != "handleListAutomationActionIntents" {
		t.Fatalf(
			"unexpected automation intent list operation: id=%q handler=%v",
			intentList.Get.OperationID,
			intentList.Get.Extensions["x-fugue-handler"],
		)
	}
	intentListResponse := intentList.Get.Responses.Value("200")
	testkit.Require(t, !(intentListResponse == nil || intentListResponse.Value == nil ||
		intentListResponse.Value.Content.Get("application/json") == nil ||
		intentListResponse.Value.Content.Get("application/json").Schema.Ref != "#/components/schemas/AutomationActionIntentListResponse"), "automation intent list must return AutomationActionIntentListResponse")

	intentItem := doc.Paths.Find("/v1/automation-intents/{intent_id}")
	testkit.Require(t, !(intentItem == nil || intentItem.Get == nil), "missing GET /v1/automation-intents/{intent_id} operation")
	testkit.Require(t, !(intentItem.Post != nil || intentItem.Put != nil || intentItem.Patch != nil || intentItem.Delete != nil), "automation intent item must be append-only and read-only")
	if intentItem.Get.OperationID != "getAutomationActionIntent" ||
		intentItem.Get.Extensions["x-fugue-handler"] != "handleGetAutomationActionIntent" {
		t.Fatalf(
			"unexpected automation intent show operation: id=%q handler=%v",
			intentItem.Get.OperationID,
			intentItem.Get.Extensions["x-fugue-handler"],
		)
	}
	intentID := intentItem.Get.Parameters.GetByInAndName("path", "intent_id")
	testkit.Require(t, !(intentID == nil || !intentID.Required), "automation intent_id path parameter must be required")
	intentResponse := intentItem.Get.Responses.Value("200")
	testkit.Require(t, !(intentResponse == nil || intentResponse.Value == nil ||
		intentResponse.Value.Content.Get("application/json") == nil ||
		intentResponse.Value.Content.Get("application/json").Schema.Ref != "#/components/schemas/AutomationActionIntentResponse"), "automation intent show must return AutomationActionIntentResponse")

	intentSchema := doc.Components.Schemas["AutomationActionIntent"]
	testkit.Require(t, !(intentSchema == nil || intentSchema.Value == nil), "missing AutomationActionIntent schema")
	for _, property := range []string{"mode", "status", "production_mutation_allowed"} {
		schema := intentSchema.Value.Properties[property]
		testkit.Requiref(t, !(schema == nil || schema.Value == nil || len(schema.Value.Enum) != 1), "automation intent %s must have a single observe-only enum", property)
	}
}
