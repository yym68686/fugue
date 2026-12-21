package storagecapacity

import (
	"encoding/json"
	"testing"

	"fugue/internal/model"
)

func TestDefaultExclusionsAndAdoptionIsolation(t *testing.T) {
	p := Disabled("managed")
	p.Stage, p.Contract, p.Percent = "default", "shared_ceiling", 100
	spec := model.AppSpec{Replicas: 1, PersistentStorage: &model.AppPersistentStorageSpec{StorageSize: "1Gi", Mode: "movable_rwo", Mounts: []model.AppPersistentStorageMount{{Kind: "directory", Path: "/data"}}}}
	for name, change := range map[string]func(*model.AppSpec){
		"database": func(s *model.AppSpec) { s.Postgres = &model.AppPostgresSpec{} },
		"shared":   func(s *model.AppSpec) { s.PersistentStorage.SharedSubPath = "part" },
		"replicas": func(s *model.AppSpec) { s.Replicas = 2 },
		"path":     func(s *model.AppSpec) { s.PersistentStorage.StoragePath = "/data" },
		"existing": func(s *model.AppSpec) { s.PersistentStorage.ClaimName = "owned" },
		"pinned":   func(s *model.AppSpec) { s.PersistentStorage.StorageClassName = "legacy" },
	} {
		t.Run(name, func(t *testing.T) {
			s := spec.DeepCopy()
			change(&s)
			if choice, err := p.ResolveNew("owner", s, ""); err != nil || choice.Source != "" {
				t.Fatalf("reclassified an excluded workload: %+v %v", choice, err)
			}
		})
	}
	for _, actor := range []string{"", model.ActorTypeWorkload} {
		choice, err := p.ResolveNew("owner", spec, actor)
		if err != nil || choice.Source != "runtime_default" || choice.Amount.Limit != 1<<30 || choice.Amount.Reserved != 0 {
			t.Fatalf("bad default %+v %v", choice, err)
		}
	}
	var r Request
	if err := json.Unmarshal([]byte(`{"adoption":{"source":{"claim_name":"other"}}}`), &r); err != nil || r.Adoption != nil {
		t.Fatal("tenant input constructed an operator review")
	}
}
