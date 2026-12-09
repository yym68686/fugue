package releaseretirement

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"fugue/internal/model"
	"fugue/internal/releaseretirement/contract"
	"fugue/internal/testkit"
)

func TestWorkerResumesSweepAndChecksTenant(t *testing.T) {
	var worker Worker
	var sweep func(context.Context) error
	var retired, deferred []string
	var reads []string
	readFailure := errors.New("temporary app lookup failure")
	retireFailure := errors.New("temporary retirement failure")
	inputs := SweepInputs{
		ListTargets: func(context.Context) ([]contract.Target, error) {
			return []contract.Target{
				{AppID: "delta", TenantID: "tenant"},
				{AppID: "charlie", TenantID: "tenant"},
				{AppID: "bravo", TenantID: "tenant"},
				{AppID: "alpha", TenantID: "tenant"},
				{AppID: "echo", TenantID: "tenant"},
			}, nil
		},
		GetApp: func(id string) (model.App, bool, error) {
			reads = append(reads, id)
			switch id {
			case "bravo":
				if len(reads) == 2 {
					return model.App{}, false, readFailure
				}
			case "charlie":
				return model.App{}, false, nil
			case "delta":
				return model.App{ID: id, TenantID: "new-tenant"}, true, nil
			}
			return model.App{ID: id, TenantID: "tenant"}, true, nil
		},
		Retire: func(_ context.Context, app model.App) error {
			retired = append(retired, app.ID)
			if app.ID == "echo" {
				return retireFailure
			}
			return nil
		},
		ReportError: func(app model.App, err error) {
			testkit.Checkf(t, errors.Is(err, retireFailure), "reported error = %v", err)
			deferred = append(deferred, app.ID)
		},
	}
	stop := worker.Start(func(run func(context.Context) error) func() {
		sweep = run
		return func() {
			testkit.Check(t, worker.Active(), "worker became inactive before scheduled work joined")
		}
	}, inputs)
	testkit.Require(t, worker.Active(), "worker inactive after start")
	if err := sweep(context.Background()); !errors.Is(err, readFailure) {
		t.Fatalf("first sweep error = %v, want %v", err, readFailure)
	}
	if err := sweep(context.Background()); err != nil {
		t.Fatalf("second sweep error = %v", err)
	}
	stop()
	testkit.Require(t, !worker.Active(), "worker still active after stop")
	if want := []string{"alpha", "bravo", "charlie", "delta", "echo", "alpha", "bravo"}; !reflect.DeepEqual(reads, want) {
		t.Errorf("lookups = %v, want %v", reads, want)
	}
	if want := []string{"alpha", "echo", "alpha", "bravo"}; !reflect.DeepEqual(retired, want) {
		t.Errorf("retirements = %v, want %v", retired, want)
	}
	if want := []string{"echo"}; !reflect.DeepEqual(deferred, want) {
		t.Errorf("deferred retirements = %v, want %v", deferred, want)
	}
}
