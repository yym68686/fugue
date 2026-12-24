package api

import (
	"context"
	"slices"

	"golang.org/x/sync/errgroup"

	"fugue/internal/hostenrollment"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/store"
)

// Capture under the normal producer's read context. Never return a tenant
// projection to the publisher or use the producer identity for the write.
func (s *Server) previewFleetMaintenance(ctx context.Context, d hostenrollment.DNSMaintenance, old, next model.PlatformArtifact) (string, error) {
	var pair [2]platformIntentProjectionResponse
	g, ctx := errgroup.WithContext(ctx)
	for i, a := range []model.PlatformArtifact{old, next} {
		g.Go(func() error {
			policy, err := platformproducer.Decode(a)
			if err != nil {
				return err
			}
			view, err := s.capturePlatformIntentForProducer(ctx, platformProducerPrincipal(), policy)
			if err != nil {
				return err
			}
			if err = summarizeRuntimePreview(&view); err != nil {
				return err
			}
			pair[i] = view
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return "", err
	}
	return checkMaintenancePreviews(d, pair[0], pair[1])
}

// The physical answer ordering and selector are derived from eligible
// endpoints. All other constraints and the business intent must be identical.
func maintenancePolicyDigest(p platformconfig.PolicySnapshot) (string, error) {
	p.Generation = ""
	p.DNSAnswerRules = slices.Clone(p.DNSAnswerRules)
	for i := range p.DNSAnswerRules {
		p.DNSAnswerRules[i].PhysicalOrder = nil
		p.DNSAnswerRules[i].SelectionMode = ""
	}
	return platformconfig.Digest(p)
}

func checkMaintenancePreviews(d hostenrollment.DNSMaintenance, before, after platformIntentProjectionResponse) (string, error) {
	if before.BusinessSnapshotRevision == "" || after.BusinessSnapshotRevision == "" ||
		before.RuntimeSummary == nil || after.RuntimeSummary == nil ||
		before.Intent.SchemaVersion == "" || before.Policy.SchemaVersion == "" {
		return "", store.ErrConflict
	}
	intent, err := platformconfig.Digest(before.Intent)
	if err != nil {
		return "", err
	}
	if other, err := platformconfig.Digest(after.Intent); err != nil || intent != other {
		return "", store.ErrConflict
	}
	policy, err := maintenancePolicyDigest(before.Policy)
	if err != nil {
		return "", err
	}
	if other, err := maintenancePolicyDigest(after.Policy); err != nil || policy != other {
		return "", store.ErrConflict
	}
	for _, issue := range after.Issues {
		if !slices.Contains(before.Issues, issue) {
			return "", store.ErrConflict
		}
	}

	endpoints := after.RuntimeSnapshot.DNSEdgeEndpoints
	if len(endpoints) == 0 || len(endpoints) > 4096 {
		return "", store.ErrConflict
	}
	peer, sender := false, false
	for _, node := range endpoints {
		for _, hold := range after.hostedAddressHolds {
			if node.EdgeID == hold.EdgeID {
				return "", store.ErrConflict
			}
		}
		if node.EdgeID == d.Receiver && node.EdgeGroupID == d.Group && len(node.A) > 0 {
			peer = true
		}
		if node.EdgeID == d.Node {
			if node.EdgeGroupID != d.Group || !slices.Contains(node.A, d.Address) {
				return "", store.ErrConflict
			}
			sender = true
		}
	}
	if !peer || sender != (d.Action == "restore") {
		return "", store.ErrConflict
	}
	return platformconfig.Digest(map[string]string{"intent": intent, "policy": policy, "before": before.RuntimeSummary.FullSnapshotDigest, "after": after.RuntimeSummary.FullSnapshotDigest})
}
