package dnsserver

import (
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/dnsroutesource"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformsafety"
	"fugue/internal/routeprobe"
)

type dnsServingPayload struct {
	appVersionValidUntil       time.Time
	publicationInputsDigest    string
	routeSources               *dnsroutesource.Context
	sourceBindings             map[string]*model.TrafficReleaseBinding
	sourceRequirements         map[string]platformconfig.DNSReadinessProbe
	sourceRecoveryKeys         map[string]string
	PreviousTrafficPublication *platformconfig.PreviousTrafficPublicationInput `json:"previous_traffic_publication,omitempty"`
	previousBindings           map[string]*model.TrafficReleaseBinding
	previousCells              map[string]string
	CellRoutePublications      []platformconfig.CellRoutePublicationInput `json:"cell_route_publications,omitempty"`
	CellDNSSource              *platformconfig.CellDNSPlanSource          `json:"cell_dns_source,omitempty"`
	cellBindings               map[string]*model.TrafficReleaseBinding
	cellNodes                  map[string]string
	Schema                     string                           `json:"schema_version"`
	Generation                 string                           `json:"generation"`
	Records                    []platformconfig.DNSIntent       `json:"records"`
	Views                      []platformconfig.DNSConsumerView `json:"consumer_views"`
	Plan                       *platformconfig.DNSReadinessPlan `json:"readiness_plan"`
	Queries                    []platformconfig.DNSQueryView    `json:"query_views"`
	Policy                     platformconfig.PolicySnapshot    `json:"policy"`
	Lineage                    platformconfig.Lineage           `json:"lineage"`
}

func (p dnsServingPayload) checkpointValidUntil(appliedAt time.Time) time.Time {
	until := appliedAt.Add(time.Duration(p.Policy.MaxStaleSeconds) * time.Second)
	if !p.appVersionValidUntil.IsZero() && p.appVersionValidUntil.Before(until) {
		return p.appVersionValidUntil
	}
	return until
}

func (p dnsServingPayload) checkpointExpired(appliedAt, now time.Time) bool {
	return p.checkpointValidUntil(appliedAt).Before(now) ||
		(!p.appVersionValidUntil.IsZero() && !p.appVersionValidUntil.After(now))
}

func (s *Service) verifyDNSServingRelease(parent model.PlatformArtifact, c dnsPlatformCandidate) (dnsServingPayload, string, error) {
	return s.verifyDNSRelease(parent, c, true)
}

func (s *Service) verifyDNSRelease(parent model.PlatformArtifact, c dnsPlatformCandidate, serving bool) (dnsServingPayload, string, error) {
	_, p, err := s.decodePlatformDNSCandidate(c, c.Assignment)
	if err != nil {
		return dnsServingPayload{}, "", err
	}
	return s.verifyDecodedDNSRelease(parent, c, serving, p)
}

// Only for the payload returned by decodePlatformDNSCandidate in this call.
// No payload or trust verdict is cached across observations; serving/renewal
// workers remain independent and every parent is verified against current keys.
func (s *Service) verifyDecodedDNSRelease(parent model.PlatformArtifact, c dnsPlatformCandidate, serving bool, p dnsServingPayload) (dnsServingPayload, string, error) {
	fail := func() (dnsServingPayload, string, error) {
		return dnsServingPayload{}, "", errors.New("DNS serving ReleaseSet binding invalid")
	}
	a, child, r := c.Assignment, c.Artifact, c.Release
	if a.ReleaseChannel != "gray" && a.ReleaseChannel != "full" && (serving || a.ReleaseChannel != "shadow") {
		return fail()
	}
	keys := s.platformDNSKeys()
	if parent.ArtifactKind != model.PlatformArtifactKindReleaseSet || parent.ID != a.ReleaseSetID || parent.Status != model.PlatformArtifactStatusValidated || parent.ScopeKey != a.ScopeKey || parent.ScopeKey != r.ScopeKey || parent.Generation != r.Generation || !platformsafety.EvaluateArtifactIntegrity(parent, keys).Pass {
		return fail()
	}
	if binding, err := platformconfig.AppVersionPublicationFromArtifact(parent); err != nil {
		return fail()
	} else if binding != nil {
		if !binding.ValidUntil.After(time.Now()) {
			return fail()
		}
		p.appVersionValidUntil = binding.ValidUntil
	}
	var set platformconfig.ReleaseSet
	raw, _ := json.Marshal(parent.Content)
	_, compositionErr := platformconfig.ValidateReleaseComposition(parent)
	if json.Unmarshal(raw, &set) != nil || set.SchemaVersion != platformconfig.SchemaVersion || set.Generation != parent.Generation || set.Scope != parent.ScopeKey || compositionErr != nil {
		return fail()
	}
	routeID := ""
	seen := map[string]bool{}
	ids := map[string]bool{}
	member := false
	for i, id := range set.ArtifactIDs {
		kind := set.ArtifactKinds[i]
		if id == "" || ids[id] || seen[kind] {
			return fail()
		}
		ids[id], seen[kind] = true, true
		switch kind {
		case model.PlatformArtifactKindEdgeRouteBundle:
			routeID = id
		case child.ArtifactKind:
			member = id == child.ID
		case model.PlatformArtifactKindCaddyRouteConfig:
		default:
			return fail()
		}
	}
	if (set.PublicationRole != platformconfig.PublicationRoleCellDNS && (routeID == "" || !seen[model.PlatformArtifactKindCaddyRouteConfig])) || !member || !reflect.DeepEqual(set.Lineage, platformconfig.LineageFromArtifact(child)) || !reflect.DeepEqual(set.Lineage, platformconfig.LineageFromArtifact(parent)) || platformconfig.ValidateTrafficCohortProjection(parent, child) != nil {
		return fail()
	}
	if topology, err := platformconfig.TrafficConsumersFromRelease(parent); err != nil || topology != nil && (topology.AuthorityCellID != s.Config.EdgeGroupID || !slices.Contains(topology.DNSNodeIDs, s.Config.DNSNodeID)) {
		return fail()
	}
	if r.ReleaseChannel == "gray" {
		groups, err := platformconfig.ResolveTrafficCanary(parent, r.CanaryRuleRef)
		if err != nil || !platformconfig.TrafficCanaryContains(groups, s.Config.EdgeGroupID) {
			return fail()
		}
	} else if r.CanaryRuleRef != "" {
		return fail()
	}
	if !reflect.DeepEqual(p.Lineage, set.Lineage) || p.Plan == nil || p.Policy.DNSReadiness == nil || len(p.Queries) == 0 || len(p.Policy.DNSAuthorities) == 0 {
		return fail()
	}
	if err := populateDNSCellBindings(&p); err != nil {
		return fail()
	}
	// Independent DNS has already replayed its entire plan from signed Cell
	// routes in verifyPlatformDNSCandidate. That replay validates active quorum
	// and explicit inactive omissions. The legacy approximation below cannot
	// distinguish a valid omission from a missing required target.
	if set.PublicationRole != platformconfig.PublicationRoleCellDNS && !dnsEdgeSelectionRequirementsComplete(p.Plan, p.Policy.EdgeSelectionConstraints) {
		return fail()
	}
	consumers := map[string]*platformconfig.DNSConsumerIntent{}
	for _, v := range p.Views {
		c := consumers[v.NodeID]
		if c == nil {
			c = &platformconfig.DNSConsumerIntent{NodeID: v.NodeID}
			consumers[v.NodeID] = c
		}
		c.Zones = append(c.Zones, v.Zone)
	}
	declared := []platformconfig.DNSConsumerIntent{}
	for _, c := range consumers {
		declared = append(declared, *c)
	}
	if platformconfig.ValidateDNSAuthorityOwnership(p.Policy.DNSAuthorities, declared) != nil {
		return fail()
	}
	if err := compactDNSPublicationInputs(&p); err != nil {
		return fail()
	}
	return p, routeID, nil
}

func dnsEdgeSelectionRequirementsComplete(plan *platformconfig.DNSReadinessPlan, constraints []platformconfig.EdgeSelectionConstraint) bool {
	if len(constraints) == 0 {
		return true
	}
	if plan == nil {
		return false
	}
	for _, constraint := range constraints {
		edges := make(map[string]bool)
		probes := make(map[string]platformconfig.DNSReadinessProbe)
		for _, probe := range plan.Probes {
			if probe.Hostname == constraint.Hostname {
				probes[probe.ID] = probe
			}
		}
		for _, record := range plan.Records {
			for _, target := range record.Targets {
				for _, id := range target.ProbeIDs {
					if probe, ok := probes[id]; ok && probe.EdgeID == target.EdgeID && probe.EdgeGroupID == target.EdgeGroupID && probe.Address == target.Address {
						edges[target.EdgeID] = true
					}
				}
			}
		}
		if len(edges) < constraint.MinCandidates {
			return false
		}
	}
	return true
}
func (s *Service) platformDNSKeys() bundleauth.Keyring {
	return bundleauth.NewKeyring(s.Config.BundleSigningKey, s.Config.BundleSigningKeyID, s.Config.BundleSigningPreviousKey, s.Config.BundleSigningPreviousKeyID, s.Config.BundleRevokedKeyIDs)
}

func dnsProofMatchesRelease(proof routeprobe.Proof, parent model.PlatformArtifact, c dnsPlatformCandidate, routeID string, payload ...dnsServingPayload) bool {
	if parent.Content["publication_role"] == platformconfig.PublicationRoleCellDNS {
		if len(payload) != 1 {
			return false
		}
		p := payload[0]
		if p.routeSources != nil {
			for _, requirement := range p.Plan.Probes {
				for _, ref := range platformconfig.DNSReadinessProofReferences(requirement, proof.EdgeID, proof.GroupID, proof.Digest) {
					if b := p.sourceBindings[ref]; b != nil && reflect.DeepEqual(b, proof.TrafficRelease) {
						return true
					}
				}
			}
			return false
		}
		cell := p.cellNodes[proof.EdgeID]
		if cell == proof.GroupID {
			if b := p.cellBindings[cell]; b != nil && reflect.DeepEqual(b, proof.TrafficRelease) {
				return true
			}
		}
		if cell != "" && p.previousCells[proof.GroupID] == cell {
			b := p.previousBindings[proof.GroupID]
			return b != nil && reflect.DeepEqual(b, proof.TrafficRelease)
		}
		return false
	}
	b := proof.TrafficRelease
	return b != nil && b.ReleaseSetID == parent.ID && b.ReleaseSetDigest == parent.ContentHash && b.RouteArtifactID == routeID && b.PolicyDigest == c.Artifact.Metadata["policy_digest"] && b.IntentDigest == c.Artifact.Metadata["intent_digest"] && b.InputSnapshotDigest == c.Artifact.Metadata["input_snapshot_digest"] && b.ReleaseID == c.Release.ID && b.ReleaseChannel == c.Release.ReleaseChannel && b.FencingToken == c.Release.FencingToken && b.ScopeKey == c.Assignment.ScopeKey
}

func populateDNSCellBindings(p *dnsServingPayload) error {
	if len(p.CellRoutePublications) == 0 && p.PreviousTrafficPublication == nil {
		return nil
	}
	p.previousBindings = map[string]*model.TrafficReleaseBinding{}
	if p.PreviousTrafficPublication != nil {
		if p.CellDNSSource == nil {
			return errors.New("DNS transition source missing")
		}
		aliases, err := platformconfig.RouteAuthorityAliases(p.CellDNSSource.Intent)
		if err != nil {
			return err
		}
		p.previousCells = aliases
		for group := range aliases {
			binding, err := platformconfig.PreviousTrafficPublicationBinding(*p.PreviousTrafficPublication, group)
			if err != nil {
				return err
			}
			p.previousBindings[group] = binding
		}
	}
	p.cellBindings = map[string]*model.TrafficReleaseBinding{}
	p.cellNodes = map[string]string{}
	if p.CellDNSSource != nil && platformconfig.DNSUsesRetainedRoutes(p.CellDNSSource.Intent) {
		for _, edge := range p.CellDNSSource.Intent.EdgeTopology.Edges {
			p.cellNodes[edge.ID] = edge.AuthorityCellID
		}
	}
	for _, input := range p.CellRoutePublications {
		b, err := platformconfig.CellRoutePublicationBinding(input)
		if err != nil {
			return err
		}
		p.cellBindings[input.Reference.AuthorityCellID] = b
		t, err := platformconfig.TrafficConsumersFromRelease(input.Parent)
		if err != nil {
			return err
		}
		for _, node := range t.EdgeNodeIDs {
			p.cellNodes[node] = t.AuthorityCellID
		}
	}
	return nil
}

func (p dnsServingPayload) dnsSourceApprovals() []platformconfig.DNSRouteSourceAuthorization {
	if p.CellDNSSource == nil {
		return nil
	}
	return p.CellDNSSource.Intent.DNSRouteSources
}

// Match the exact requirement, not another record's otherwise valid source.
func dnsFactMatchesRelease(f dnsReadinessFact, parent model.PlatformArtifact, c dnsPlatformCandidate, routeID string, p dnsServingPayload) bool {
	if f.Proof.Kind == routeprobe.StaticEdgeProofKind {
		if p.Policy.PublicationRole != "" || p.Plan == nil {
			return false
		}
		for _, r := range p.Plan.Probes {
			if r.ID == f.ProbeID && r.StaticEdge != nil {
				return dnsProofKindMatches(r, f.Proof) && platformconfig.DNSReadinessProofMatches(r, f.Proof.EdgeID, f.Proof.GroupID, f.Proof.Digest)
			}
		}
		return false
	}
	if p.routeSources == nil {
		return dnsProofMatchesRelease(f.Proof, parent, c, routeID, p)
	}
	requirement, ok := p.sourceRequirements[f.ProbeID]
	if !ok {
		return false
	}
	for _, ref := range platformconfig.DNSReadinessProofReferences(requirement, f.Proof.EdgeID, f.Proof.GroupID, f.Proof.Digest) {
		if b := p.sourceBindings[ref]; b != nil && reflect.DeepEqual(b, f.Proof.TrafficRelease) {
			return true
		}
	}
	return false
}
func (p *dnsServingPayload) indexSourceRequirements() {
	if p.routeSources == nil {
		return
	}
	p.sourceRequirements = make(map[string]platformconfig.DNSReadinessProbe, len(p.Plan.Probes))
	for _, r := range p.Plan.Probes {
		p.sourceRequirements[r.ID] = r
	}
}

// The authenticated artifact already retains the complete publication inputs.
// Serving needs only their derived bindings. Preserve a complete content digest
// for release-bridge equivalence before dropping the second decoded object graph.
func compactDNSPublicationInputs(p *dnsServingPayload) error {
	digest, err := platformconfig.Digest(struct {
		Previous *platformconfig.PreviousTrafficPublicationInput
		Cells    []platformconfig.CellRoutePublicationInput
	}{p.PreviousTrafficPublication, p.CellRoutePublications})
	if err != nil {
		return err
	}
	p.publicationInputsDigest = digest
	p.PreviousTrafficPublication, p.CellRoutePublications = nil, nil
	return nil
}
