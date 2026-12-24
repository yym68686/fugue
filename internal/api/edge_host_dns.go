package api

import (
	"context"
	"net/http"
	"time"

	"fugue/internal/auth"
	"fugue/internal/hostenrollment"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
	"fugue/internal/store"
)

type edgeDNSStatus struct {
	EdgeID      string                                `json:"edge_id"`
	Group       string                                `json:"group"`
	Address     string                                `json:"address"`
	Invocation  string                                `json:"invocation"`
	Hold        string                                `json:"hold"`
	Producer    model.PlatformPublicationPrecondition `json:"producer"`
	Full        model.PlatformPublicationPrecondition `json:"full"`
	GrayPending bool                                  `json:"gray_pending"`
	Verified    bool                                  `json:"verified"`
	Evidence    string                                `json:"verification_evidence_hash"`
}

type edgeDNSBaseline struct {
	status           edgeDNSStatus
	selected         hostenrollment.Selection
	producer, source model.PlatformArtifact
}

func edgeDNSPin(a model.PlatformArtifact, r model.PlatformArtifactRelease) model.PlatformPublicationPrecondition {
	return model.PlatformPublicationPrecondition{ArtifactID: a.ID, ContentHash: a.ContentHash, ReleaseID: r.ID, FencingToken: r.FencingToken}
}

// The published policy, the selected full, and the hosts' actual DNS answers
// are separate facts. Return only the first two to this limited caller.
func (s *Server) edgeDNSBaseline(ctx context.Context, id string, grant hostenrollment.FleetGrant) (edgeDNSBaseline, error) {
	var b edgeDNSBaseline
	selected, err := s.store.BoundHostSelection(ctx, id, grant)
	if err != nil {
		return b, store.ErrConflict
	}
	active, rel, ok, err := s.store.GetActivePlatformArtifactWithReaderContext(ctx, model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope, "shadow", nil)
	if err != nil || !ok || s.store.VerifyPlatformArtifactIntegrity(active) != nil {
		return b, store.ErrConflict
	}
	policy, err := platformproducer.Decode(active)
	if err != nil || policy.Mode != "serving" || policy.TargetScope != "global" || policy.PublicationRole != "" ||
		policy.RoutePlacementTransition != nil || policy.Serving == nil || policy.Serving.SinglePublication || policy.DNSPolicyArtifactID == "" {
		return b, store.ErrConflict
	}
	source, err := s.store.GetPlatformArtifactReadOnlyContext(ctx, policy.DNSPolicyArtifactID)
	if err != nil || source.Status != model.PlatformArtifactStatusValidated || source.ID != policy.DNSPolicyArtifactID ||
		source.ScopeKey != "global" || source.ArtifactKind != model.PlatformArtifactKindPolicySnapshot ||
		source.ContentHash != policy.DNSPolicyDigest || s.store.VerifyPlatformArtifactIntegrity(source) != nil {
		return b, store.ErrConflict
	}
	hold, err := platformproducer.MaintenanceHold(source.Content, id, selected.Group, selected.Address)
	if err != nil {
		return b, store.ErrConflict
	}
	traffic, err := s.producedTrafficState("global")
	if err != nil || !traffic.hasFull || traffic.lkg == nil {
		return b, store.ErrConflict
	}
	full := traffic.full
	status := edgeDNSStatus{EdgeID: id, Group: selected.Group, Address: selected.Address, Invocation: selected.Receiver.Invocation, Hold: hold,
		Producer: edgeDNSPin(active, rel), Full: edgeDNSPin(traffic.fullArtifact, full)}
	status.GrayPending = traffic.hasGray && traffic.gray.ArtifactID != full.ArtifactID && traffic.gray.ReleasedAt.After(full.ReleasedAt)
	if isProducedTraffic(full) && full.VerificationState == model.PlatformArtifactVerificationStateVerified &&
		full.VerifiedLKGGeneration == traffic.fullArtifact.Generation && traffic.fullArtifact.Metadata[platformproducer.PolicyReleaseMetadata] == rel.ID &&
		traffic.lkg.VerifiedByReleaseID == full.ID && platformsafety.EvaluatePlatformLKGSnapshot(*traffic.lkg, traffic.fullArtifact, s.bundleKeyring(), time.Now().UTC()).Pass {
		status.Verified = true
		status.Evidence = traffic.lkg.VerificationEvidenceHash
	}
	return edgeDNSBaseline{status, selected, active, source}, nil
}

func (s *Server) handleGetEdgeDNSMaintenance(w http.ResponseWriter, r *http.Request) {
	p, ok := requireAdminOrFleet(w, r, "administrator or sender Fleet key required")
	if !ok {
		return
	}
	g, _ := hostenrollment.FleetAccess(p)
	b, err := s.edgeDNSBaseline(r.Context(), r.PathValue("edge_id"), g)
	if err != nil {
		httpx.WriteError(w, http.StatusConflict, "verified standalone DNS baseline unavailable")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	httpx.WriteJSON(w, http.StatusOK, b.status)
}

func (s *Server) handlePublishEdgeDNSMaintenance(w http.ResponseWriter, r *http.Request) {
	p := mustPrincipal(r)
	if !auth.FleetRequest(r, p) {
		httpx.WriteError(w, http.StatusForbidden, "sender Fleet key required")
		return
	}
	g, _ := hostenrollment.FleetAccess(p)
	var payload map[string]string
	r.Body = http.MaxBytesReader(w, r.Body, 8192)
	if httpx.DecodeJSON(r, &payload) != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid signed request")
		return
	}
	d, err := hostenrollment.VerifyDNSMaintenance(payload, g, time.Now().UTC())
	if err != nil {
		httpx.WriteError(w, http.StatusForbidden, "invalid Fleet maintenance signature or target")
		return
	}
	ctx := r.Context()
	b, err := s.edgeDNSBaseline(ctx, d.Node, g)
	if err != nil || !b.matches(d) {
		httpx.WriteError(w, http.StatusConflict, "signed listener or publication fence changed")
		return
	}
	dns, err := platformproducer.MaintenanceDNS(b.source.Content, d.Action, d.Node, d.Group, d.Address, d.Head)
	if err != nil {
		httpx.WriteError(w, http.StatusConflict, "maintenance hold conflict")
		return
	}
	source, err := s.ensureMaintenanceInput(ctx, p, "global", dns)
	if err != nil {
		httpx.WriteError(w, http.StatusConflict, "maintenance DNS input rejected")
		return
	}
	next := platformproducer.MaintenanceProducer(b.producer.Content, source, d.Head)
	candidate, err := s.ensureMaintenanceInput(ctx, p, platformproducer.Scope, next)
	if err != nil {
		httpx.WriteError(w, http.StatusConflict, "maintenance producer input rejected")
		return
	}
	digest, err := s.previewFleetMaintenance(ctx, d, b.producer, candidate)
	if err != nil {
		httpx.WriteError(w, http.StatusConflict, "paired maintenance preview did not converge")
		return
	}
	release, err := s.store.ReleaseFleetMaintenance(ctx, candidate, d, payload, p)
	if err != nil {
		s.logPlatformReleaseRejection(candidate, "shadow", err)
		httpx.WriteError(w, http.StatusConflict, "maintenance activation rejected, recheck authority")
		return
	}
	s.appendAudit(p, "edge_host.dns_maintenance", "edge_node", d.Node, "", map[string]string{"action": d.Action, "head": d.Head, "release_id": release.ID, "preview_digest": digest, "updater": d.Updater})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"producer": edgeDNSPin(candidate, release), "head": d.Head, "action": d.Action, "preview_digest": digest})
}

func (b edgeDNSBaseline) matches(d hostenrollment.DNSMaintenance) bool {
	return b.status.Verified && !b.status.GrayPending && d.Matches(b.selected) &&
		b.status.Producer == d.Precondition.PreviousPolicy && b.status.Full == d.Precondition.ServingFull &&
		b.status.Evidence != "" && b.status.Evidence == d.Precondition.VerificationEvidenceHash
}

func (s *Server) ensureMaintenanceInput(ctx context.Context, p model.Principal, scope string, content map[string]any) (model.PlatformArtifact, error) {
	artifact, created, err := s.store.EnsurePlatformArtifactContext(ctx, model.PlatformArtifact{
		ArtifactKind: model.PlatformArtifactKindPolicySnapshot, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: scope}, Generation: content["generation"].(string),
		Content: content, CreatedByType: p.ActorType, CreatedByID: p.ActorID})
	if err != nil {
		return artifact, err
	}
	if created {
		s.appendAudit(p, "platform_artifact.draft_created", "platform_artifact", artifact.ID, "", map[string]string{"scope_key": scope, "content_hash": artifact.ContentHash})
	}
	if err := validatePlatformPolicyArtifact(artifact); err != nil {
		return artifact, err
	}
	if artifact.Status != model.PlatformArtifactStatusValidated {
		results := validatePlatformArtifactDraft(artifact)
		artifact, err = s.store.ValidatePlatformArtifactContext(ctx, artifact.ID, results)
		if err != nil {
			return artifact, err
		}
		if !platformArtifactValidationPass(results) || artifact.Status != model.PlatformArtifactStatusValidated {
			return artifact, store.ErrConflict
		}
		s.appendAudit(p, "platform_artifact.validated", "platform_artifact", artifact.ID, "", map[string]string{"scope_key": scope, "content_hash": artifact.ContentHash})
	}
	return artifact, s.store.VerifyPlatformArtifactIntegrity(artifact)
}
