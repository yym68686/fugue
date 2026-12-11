package store

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
)

func TestValidateRetainedTrafficMetadataRespectsRecoveryExpiryFlag(t *testing.T) {
	now := time.Date(2026, 12, 11, 8, 0, 0, 0, time.UTC)
	raw, err := json.Marshal([]platformconfig.RetainedTrafficPartition{{
		TenantID:        "tenant-1",
		AppID:           "app-1",
		RouteArtifactID: "artifact-route-1",
		ExpiresAt:       now.Add(-time.Hour),
	}})
	if err != nil {
		t.Fatal(err)
	}
	child := model.PlatformArtifact{
		ID:           "artifact-route-child",
		ArtifactKind: model.PlatformArtifactKindEdgeRouteBundle,
		Metadata:     map[string]string{platformconfig.RetainedTrafficPartitionsMetadata: string(raw)},
	}
	if err := validateRetainedTrafficExpiry(child, now); !errors.Is(err, ErrConflict) {
		t.Fatalf("ordinary admission accepted expired retained traffic: %v", err)
	}
	if err := validateRetainedTrafficMetadata(child, now, false); err != nil {
		t.Fatalf("verified recovery rejected expired retained traffic: %v", err)
	}
	child.Metadata[platformconfig.RetainedTrafficPartitionsMetadata] = "{"
	if err := validateRetainedTrafficMetadata(child, now, false); !errors.Is(err, ErrConflict) {
		t.Fatalf("verified recovery accepted corrupt retained traffic: %v", err)
	}
}
