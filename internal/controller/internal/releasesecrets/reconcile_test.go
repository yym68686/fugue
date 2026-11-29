package releasesecrets

import (
	"context"
	"testing"

	"fugue/internal/model"
)

func TestPreserveProtectsRetainedAndTerminatingWorkloadSecrets(t *testing.T) {
	references := func(name string) map[string]any {
		return map[string]any{"volumes": []map[string]any{{"secret": map[string]any{"secretName": name}}}}
	}
	protected := map[string]struct{}{"current-secret": {}}
	cluster := Cluster{
		GetDeployment: func(_ context.Context, name string) (map[string]any, bool, error) {
			if name != "retained" {
				t.Fatalf("read unrelated Deployment %q", name)
			}
			return map[string]any{"spec": map[string]any{"template": map[string]any{"spec": references("retained-secret")}}}, true, nil
		},
		ListPods: func(_ context.Context, selector string) ([]map[string]any, bool, error) {
			if selector != "owner=app" {
				t.Fatalf("read unrelated Pods %q", selector)
			}
			return []map[string]any{{"spec": references("terminating-secret")}}, true, nil
		},
	}
	err := Preserve(t.Context(), cluster, nil, "namespace", model.App{},
		[]string{"current", "retained", "orphaned"}, []string{"current-secret", "retained-secret", "terminating-secret", "orphaned-secret"},
		[]string{"owner=app"}, map[string]struct{}{"current": {}}, map[string]struct{}{"current": {}, "retained": {}}, protected)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"current-secret", "retained-secret", "terminating-secret"} {
		if _, found := protected[name]; !found {
			t.Errorf("referenced Secret %q is unprotected", name)
		}
	}
	if len(protected) != 3 {
		t.Fatalf("unreferenced Secret is protected: %v", protected)
	}
}

func TestPreserveRejectsIncompleteInventory(t *testing.T) {
	cluster := Cluster{
		ListPods: func(context.Context, string) ([]map[string]any, bool, error) {
			return nil, false, nil
		},
	}
	err := Preserve(t.Context(), cluster, nil, "namespace", model.App{}, nil, []string{"possible-orphan"},
		[]string{"owner=app"}, nil, nil, map[string]struct{}{})
	if err == nil {
		t.Fatal("incomplete Pod inventory authorized pruning")
	}
}
