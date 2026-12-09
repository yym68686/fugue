package sharedplacement

import (
	"errors"
	"testing"

	"fugue/internal/model"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/testkit"
)

type placementStore struct {
	t         *testing.T
	ensureErr error
	ensured   []map[string]string
}

func (s *placementStore) EnsureManagedSharedLocationRuntime(labels map[string]string) error {
	s.ensured = append(s.ensured, labels)
	return s.ensureErr
}

func (s *placementStore) ListRuntimes(tenant string, admin bool) ([]model.Runtime, error) {
	s.t.Helper()
	if tenant != "" || !admin || len(s.ensured) != 1 {
		s.t.Fatalf("expected to list global runtimes after ensuring one location, got %q %t %v", tenant, admin, s.ensured)
	}
	return []model.Runtime{
		{ID: "base", Type: model.RuntimeTypeManagedShared, Status: model.RuntimeStatusActive},
		{ID: "location-us", Type: model.RuntimeTypeManagedShared, Status: model.RuntimeStatusActive,
			Labels: map[string]string{runtimepkg.LocationCountryCodeLabelKey: "us"}},
		{ID: "location-de", Type: model.RuntimeTypeManagedShared, Status: model.RuntimeStatusActive,
			Labels: map[string]string{runtimepkg.LocationCountryCodeLabelKey: "de"}},
	}, nil
}

func TestRuntimeForNodeEnsuresOnlyTheObservedLocationAndUsesMostSpecificSelector(t *testing.T) {
	t.Parallel()
	state := &placementStore{t: t, ensureErr: errors.New("ensure unavailable")}
	labels := map[string]string{
		runtimepkg.SharedPoolLabelKey:          runtimepkg.SharedPoolLabelValue,
		runtimepkg.LocationCountryCodeLabelKey: "us",
	}
	var ensureErr error
	id, err := RuntimeForNode(state, "node-us", labels, func(err error) { ensureErr = err })
	testkit.Requiref(t, !(err != nil || id != "location-us" || !errors.Is(ensureErr, state.ensureErr)), "runtime=%q list error=%v ensure error=%v", id, err, ensureErr)
	if location := state.ensured[0]; len(location) != 1 || location[runtimepkg.LocationCountryCodeLabelKey] != "us" {
		t.Fatalf("ensured unexpected location %v", location)
	}
}
