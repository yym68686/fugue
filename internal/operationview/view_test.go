package operationview

import (
	"context"
	"errors"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"reflect"
	"testing"
	"time"
)

type representativeReads struct {
	Repository
	operations map[string]model.Operation
	apps       map[string]model.App
	links      map[string]string
	linkIDs    []string
	starts     map[string]time.Time
	filter     Filter
	timingIDs  []string
}

func (r *representativeReads) GetOperation(id string) (model.Operation, error) {
	op, found := r.operations[id]
	if !found {
		return model.Operation{}, errors.New("not found")
	}
	return op, nil
}
func (r *representativeReads) GetApp(id string) (model.App, error) {
	app, found := r.apps[id]
	if !found {
		return model.App{}, errors.New("not found")
	}
	return app, nil
}
func (r *representativeReads) QueuedDeployments(_ context.Context, ids []string) (map[string]string, error) {
	r.linkIDs = append(r.linkIDs, ids...)
	return r.links, nil
}
func (r *representativeReads) FirstDeployExecutionStarts(_ context.Context, ids []string) (map[string]time.Time, error) {
	r.timingIDs = ids
	return r.starts, nil
}
func (r *representativeReads) ListOperationSummariesFiltered(_ string, _ bool, f Filter) ([]model.Operation, error) {
	r.filter = f
	return nil, nil
}

func TestProjectAuthorizationIsBoundToBothOperationAndApp(t *testing.T) {
	principal := model.Principal{TenantID: "tenant", ProjectID: "project"}
	reads := &representativeReads{operations: map[string]model.Operation{"visible": {ID: "visible", TenantID: "tenant", AppID: "visible"}, "foreign": {ID: "foreign", TenantID: "foreign", AppID: "visible"}, "confused": {ID: "confused", TenantID: "tenant", AppID: "foreign"}, "unrelated": {ID: "unrelated", TenantID: "tenant", AppID: "unrelated"}}, apps: map[string]model.App{"visible": {ID: "visible", TenantID: "tenant", ProjectID: "project"}, "foreign": {ID: "foreign", TenantID: "foreign", ProjectID: "project"}, "unrelated": {ID: "unrelated", TenantID: "tenant", ProjectID: "other"}}}
	if op, err := LoadAuthorized(reads, principal, " visible "); err != nil || op.ID != "visible" {
		t.Fatalf("op=%v err=%v", op, err)
	}
	for _, id := range []string{"foreign", "confused", "unrelated"} {
		if _, err := LoadAuthorized(reads, principal, id); !errors.Is(err, ErrNotVisible) {
			t.Fatalf("%s Authorization error: %v", id, err)
		}
	}
	testkit.ErrIs(t, testkit.Err(List(reads, principal, Filter{TenantID: "foreign"}, false)), ErrNotVisible, "unexpected tenant authorization result")
	testkit.ErrIs(t, testkit.Err(List(reads, principal, Filter{ProjectID: "other"}, false)), ErrNotVisible, "unexpected project authorization result")
	if _, err := List(reads, principal, Filter{}, false); err != nil || reads.filter.ProjectID != "project" {
		t.Fatalf("filter=%v, err=%v", reads.filter, err)
	}
}

func TestProjectionOnlyRequestsCompletedImportsOnAuthorizedPage(t *testing.T) {
	page := []model.Operation{
		{ID: "first", Type: model.OperationTypeImport, Status: model.OperationStatusCompleted},
		{ID: "other", Type: model.OperationTypeDeploy, Status: model.OperationStatusCompleted},
		{ID: "running", Type: model.OperationTypeImport, Status: model.OperationStatusRunning},
		{ID: "last", Type: model.OperationTypeImport, Status: model.OperationStatusCompleted},
	}
	reads := &representativeReads{links: map[string]string{"first": "related"}}
	testkit.NoErr(t, ProjectQueuedDeployments(t.Context(), reads, page))
	if !reflect.DeepEqual(reads.linkIDs, []string{"first", "last"}) {
		t.Fatalf("requested links for %q", reads.linkIDs)
	}
	testkit.Require(t, page[0].QueuedDeployOperationID == "related", "missing confirmed link")
	testkit.Require(t, page[3].QueuedDeployOperationID == "", "invented missing link")
}

func TestTimingProjectionNeverChangesOriginalAttempt(t *testing.T) {
	created := time.Unix(100, 0)
	first, retry, completed := created.Add(time.Second), created.Add(2*time.Second), created.Add(3*time.Second)
	original := model.Operation{ID: "deploy", Type: model.OperationTypeDeploy, ExecutionMode: model.ExecutionModeManaged, CreatedAt: created, StartedAt: &retry, CompletedAt: &completed}
	reads := &representativeReads{starts: map[string]time.Time{"deploy": first}}
	page := []model.Operation{original, {ID: "nondeploy", Type: model.OperationTypeDelete}}
	if err := ProjectFirstDeployStarts(t.Context(), reads, page); err != nil || !page[0].StartedAt.Equal(first) {
		t.Fatalf("projection failed: %v, %v", page[0].StartedAt, err)
	}
	testkit.Require(t, original.StartedAt.Equal(retry), "projection changed the attempt snapshot")
	testkit.Require(t, reflect.DeepEqual(reads.timingIDs, []string{"deploy"}), "requested unrelated evidence")
}
