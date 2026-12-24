package store

import (
	"context"
	"database/sql"
	"time"

	"fugue/internal/hostenrollment"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/store/internal/edgeactivationpg"
)

// Both maintenance changes take place while the sender is admitted. Drain,
// switch and undrain have separate proofs, outside this transaction.
func pgCheckFleetMaintenance(ctx context.Context, tx *sql.Tx, candidate model.PlatformArtifact, req model.PlatformArtifactReleaseRequest, principal model.Principal, now time.Time) error {
	grant, err := hostenrollment.FleetAccess(principal)
	if err != nil {
		return ErrConflict
	}
	if !grant.Active() && req.FleetMaintenance == nil {
		return nil
	}
	d, err := hostenrollment.VerifyDNSMaintenance(req.FleetMaintenance, grant, now)
	if err != nil || req.ProducerReconfiguration == nil || *req.ProducerReconfiguration != d.Precondition ||
		req.ReleaseChannel != "shadow" || candidate.ScopeKey != platformproducer.Scope || candidate.ArtifactKind != model.PlatformArtifactKindPolicySnapshot {
		return ErrConflict
	}
	// Re-derive the candidate instead of trusting the pre-preview reads.
	read := func(id string) (model.PlatformArtifact, error) {
		return pgGetPlatformArtifactForUpdate(ctx, tx, id, false)
	}
	if err := matchMaintenanceContent(read, candidate, d); err != nil {
		return err
	}
	current, err := edgeactivationpg.LockControlNode(ctx, tx, d.Node)
	if err != nil {
		return mapDBErr(err)
	}
	selection, standalone, err := readBoundHostSelection(ctx, tx, d.Node, grant)
	if err != nil || !standalone || !d.Matches(selection) || current.PublicIPv6 != "" || !fleetDrainPredecessor(current, selection, true) {
		return ErrConflict
	}
	return nil
}

func matchMaintenanceContent(read func(string) (model.PlatformArtifact, error), candidate model.PlatformArtifact, d hostenrollment.DNSMaintenance) error {
	prev, err := read(d.Precondition.PreviousPolicy.ArtifactID)
	if err != nil || prev.ID != d.Precondition.PreviousPolicy.ArtifactID || prev.ContentHash != d.Precondition.PreviousPolicy.ContentHash {
		return ErrConflict
	}
	oldID, _ := prev.Content["dns_policy_artifact_id"].(string)
	newID, _ := candidate.Content["dns_policy_artifact_id"].(string)
	if oldID == "" || newID == "" || oldID == newID {
		return ErrConflict
	}
	old, err := read(oldID)
	if err != nil || old.ID != oldID || old.ContentHash != prev.Content["dns_policy_digest"] {
		return ErrConflict
	}
	next, err := read(newID)
	if err != nil || next.ID != newID {
		return ErrConflict
	}
	expected, err := platformproducer.MaintenanceDNS(old.Content, d.Action, d.Node, d.Group, d.Address, d.Head)
	if err != nil || !sameMaintenanceContent(expected, next.Content) ||
		!sameMaintenanceContent(platformproducer.MaintenanceProducer(prev.Content, next, d.Head), candidate.Content) {
		return ErrConflict
	}
	return nil
}

func sameMaintenanceContent(expected, actual map[string]any) bool {
	a, err := platformconfig.Digest(expected)
	if err != nil {
		return false
	}
	b, err := platformconfig.Digest(actual)
	return err == nil && a == b
}

func (s *Store) ReleaseFleetMaintenance(ctx context.Context, candidate model.PlatformArtifact, command hostenrollment.DNSMaintenance, envelope map[string]string, principal model.Principal) (model.PlatformArtifactRelease, error) {
	key, err := producerReconfigurationKey(candidate, command.Precondition)
	if err != nil {
		return model.PlatformArtifactRelease{}, err
	}
	req := model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow", FleetMaintenance: envelope, ProducerReconfiguration: &command.Precondition, IdempotencyKey: key, Reason: "Signed Fleet endpoint maintenance"}
	_, release, _, _, err := s.releasePlatformArtifact(ctx, candidate.ID, req, principal, nil)
	return release, err
}
