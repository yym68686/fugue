package sharedplacement

import (
	"fmt"
	"strings"

	"fugue/internal/model"
	runtimepkg "fugue/internal/runtime"
)

// Store lets Controller ensure one placement target and inspect available targets.
// Full inventory reconciliation is owned by the API inventory path.
type Store interface {
	EnsureManagedSharedLocationRuntime(map[string]string) error
	ListRuntimes(string, bool) ([]model.Runtime, error)
}

func RuntimeForNode(store Store, nodeName string, labels map[string]string, onEnsureFailure func(error)) (string, error) {
	if id := strings.TrimSpace(labels[runtimepkg.RuntimeIDLabelKey]); id != "" {
		return id, nil
	}
	if !strings.EqualFold(strings.TrimSpace(labels[runtimepkg.SharedPoolLabelKey]), runtimepkg.SharedPoolLabelValue) {
		return "", nil
	}
	if location := runtimepkg.PlacementNodeSelectorForLabels(labels); len(location) > 0 {
		if err := store.EnsureManagedSharedLocationRuntime(location); err != nil && onEnsureFailure != nil {
			onEnsureFailure(err)
		}
	}
	runtimes, err := store.ListRuntimes("", true)
	if err != nil {
		return "", fmt.Errorf("list runtimes for node %s: %w", nodeName, err)
	}
	return bestRuntime(labels, runtimes), nil
}

func bestRuntime(labels map[string]string, runtimes []model.Runtime) string {
	bestID := ""
	bestScore := -1
	for _, runtimeObj := range runtimes {
		if runtimeObj.Type != model.RuntimeTypeManagedShared {
			continue
		}
		if runtimeObj.Status != "" && runtimeObj.Status != model.RuntimeStatusActive {
			continue
		}
		selector := runtimepkg.ManagedSharedNodeSelector(runtimeObj)
		if !MatchesNodeSelector(labels, selector) {
			continue
		}
		score := len(selector)
		if score > bestScore || (score == bestScore && (bestID == "" || runtimeObj.ID < bestID)) {
			bestScore = score
			bestID = runtimeObj.ID
		}
	}
	return bestID
}

func MatchesNodeSelector(labels, selector map[string]string) bool {
	for key, value := range selector {
		if strings.TrimSpace(labels[key]) != strings.TrimSpace(value) {
			return false
		}
	}
	return true
}
