package api

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformsafety"
)

func publishedQualityOrderMatches(previous *model.DNSPhysicalSelection, record model.EdgeDNSRecord) bool {
	if previous == nil || previous.BusinessAllocation != nil || previous.Scope != "global" || model.ValidateDNSPhysicalSelection(previous) != nil {
		return false
	}
	var order []string
	var observed *time.Time
	switch record.AnswerPolicy.PolicyKind {
	case model.DNSAnswerPolicyKindPhysicalQuality:
		selection := record.AnswerPolicy.PhysicalSelection
		if model.ValidateDNSPhysicalSelection(selection) != nil || selection.BusinessAllocation != nil || selection.Scope != previous.Scope {
			return false
		}
		order, observed = selection.OrderedEdgeIDs, selection.QualityObservedAt
		if observed == nil && selection.QualityState == "measured" {
			observed = &selection.CapturedAt
		}
	case model.DNSAnswerPolicyKindPhysicalOrder:
		physical := record.AnswerPolicy.PhysicalOrder
		if model.ValidateDNSPhysicalOrder(physical) != nil {
			return false
		}
		order, observed = physical.OrderedEdgeIDs, physical.QualityObservedAt
	default:
		return false
	}
	return observed != nil && previous.QualityObservedAt != nil && observed.Equal(*previous.QualityObservedAt) && slices.Equal(order, previous.OrderedEdgeIDs)
}

type preparedPublishedOrderIndex struct {
	evidenceDigest string
	recordsByKey   map[string][]model.EdgeDNSRecord
}

func (s *Server) buildPublishedOrderIndex(ctx context.Context, parent model.PlatformArtifact) (*preparedPublishedOrderIndex, bool) {
	if _, err := platformconfig.ValidateReleaseComposition(parent); err != nil {
		return nil, false
	}
	var set platformconfig.ReleaseSet
	raw, err := immutableOrMarshalContentJSON(parent.Content)
	if err != nil || json.Unmarshal(raw, &set) != nil {
		return nil, false
	}
	for i, kind := range set.ArtifactKinds {
		if kind != model.PlatformArtifactKindDNSAnswerBundle {
			continue
		}
		member, err := s.store.GetPlatformArtifactReadOnlyContext(ctx, set.ArtifactIDs[i])
		if err != nil || member.ArtifactKind != kind || member.ScopeKey != parent.ScopeKey || member.Metadata["release_set_generation"] != parent.Generation || s.store.VerifyPlatformArtifactIntegrity(member) != nil {
			return nil, false
		}
		for _, key := range []string{"input_snapshot_digest", "intent_generation", "policy_generation", "compiler_version", "intent_digest", "policy_digest"} {
			if parent.Metadata[key] == "" || member.Metadata[key] != parent.Metadata[key] {
				return nil, false
			}
		}
		var payload struct {
			Views []platformconfig.DNSQueryView `json:"query_views"`
		}
		raw, err = immutableOrMarshalContentJSON(member.Content)
		if err != nil || json.Unmarshal(raw, &payload) != nil {
			return nil, false
		}
		idx := &preparedPublishedOrderIndex{
			evidenceDigest: member.ContentHash,
			recordsByKey:   make(map[string][]model.EdgeDNSRecord, len(payload.Views)*4),
		}
		for _, view := range payload.Views {
			for _, record := range view.Records {
				if record.Type != "A" {
					continue
				}
				key := view.NodeID + "\x00" + record.Name
				idx.recordsByKey[key] = append(idx.recordsByKey[key], record)
			}
		}
		return idx, true
	}
	return nil, false
}

func immutableOrMarshalContentJSON(content map[string]any) ([]byte, error) {
	if raw, ok := platformsafety.LookupImmutableContentJSON(content); ok {
		return raw, nil
	}
	return json.Marshal(content)
}

func (s *Server) bindPublishedQualityOrder(ctx context.Context, snapshot *edgequality.Snapshot, nodeID string, source qualityInputSource) {
	if snapshot.PreviousSelection == nil || snapshot.Scope != "global" {
		return
	}
	parent := source.parent
	var idx *preparedPublishedOrderIndex
	var ok bool
	if p, prepared := ctx.Value(historicalQualityPreparationKey{}).(*historicalQualityPreparation); prepared && p != nil {
		if _, err := preparedHistoricalQualityAdmission(ctx, source, false); err == nil {
			idx, ok = p.publishedOrderIndex(ctx, s)
		}
	}
	if !ok {
		idx, ok = s.buildPublishedOrderIndex(ctx, parent)
		if !ok {
			return
		}
	}
	key := nodeID + "\x00" + edgequality.DNSHostname(*snapshot)
	matches := 0
	for _, record := range idx.recordsByKey[key] {
		if publishedQualityOrderMatches(snapshot.PreviousSelection, record) {
			matches++
		}
	}
	if matches == 1 && s.qualityInputSourceUnchanged(ctx, source) && s.checkQualityInputSource(ctx, source) == nil {
		snapshot.HistoricalOrder = &edgequality.PublishedOrderEvidence{SourceArtifactID: parent.ID, InputDigest: parent.Metadata["input_snapshot_digest"], EvidenceDigest: idx.evidenceDigest,
			Selection: model.CloneDNSPhysicalSelection(snapshot.PreviousSelection)}
	}
}
