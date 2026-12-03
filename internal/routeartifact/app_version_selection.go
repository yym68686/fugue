package routeartifact

import (
	"bytes"
	"encoding/json"
	"io"
	"slices"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/edgetopology"
	"fugue/internal/model"
	pc "fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
)

const AppVersionSelectionKind = "app_version_selection_v1"

// AppVersionSelection adds consumer-specific selection authority to an
// immutable plan. Consumers compare the exact assignment and persist the
// returned cursor together with the apply (or explicit withdrawal). Fetching
// the same signed selection again must not renew its validity.
type AppVersionSelection struct {
	PlanID           string                                `json:"plan_id"`
	PlanDigest       string                                `json:"plan_digest"`
	Parent           model.PlatformPublicationPrecondition `json:"parent"`
	ChildID          string                                `json:"child_id"`
	ChildDigest      string                                `json:"child_digest"`
	ChildKind        string                                `json:"child_kind"`
	ChildSequence    int64                                 `json:"child_sequence"`
	ChildGeneration  string                                `json:"child_generation"`
	ExpectedSet      string                                `json:"expected_set"`
	ExpectedRevision int64                                 `json:"expected_revision"`
	Member           string                                `json:"member"`
	Component        string                                `json:"component"`
	Node             string                                `json:"node"`
	Group            string                                `json:"group"`
	Fence            int64                                 `json:"fence"`
	Previous         string                                `json:"previous,omitempty"`
	SelectedAt       time.Time                             `json:"selected_at"`
	ExpiresAt        time.Time                             `json:"expires_at"`
}

type AppVersionSelectionCursor struct {
	Fence    int64
	Decision string
}

// appVersionSelectionFor authenticates the independently supplied assignment
// and enrollment against the replayed plan. In particular, sharing a node ID
// or a ReleaseSet is not sufficient to borrow a different consumer's packet.
func appVersionSelectionFor(plan AppVersionPlan, base AppVersionBase, who platformcontrol.PlatformComponentIdentityClaims,
	assignment model.PlatformConsumerAssignment, group string) (AppVersionSelection, error) {
	var out AppVersionSelection
	var child model.PlatformArtifact
	switch who.Component {
	case model.PlatformConsumerComponentEdgeWorker:
		child = base.Route
	case model.PlatformConsumerComponentDNSServer:
		child = base.DNS
	default:
		return out, errAppVersionPlan
	}
	if who.NodeID == "" || who.ConsumerID() == "" || !edgetopology.ValidAuthorityID(group) ||
		who.AuthorityID != platformcontrol.ConsumerAuthorityID(group) ||
		who.ScopeKey != pc.GlobalScopeKey || assignment.ScopeKey != who.ScopeKey ||
		!slices.Contains(who.ArtifactKinds, child.ArtifactKind) || assignment.ArtifactKind != child.ArtifactKind ||
		assignment.ReleaseChannel != model.PlatformArtifactReleaseChannelFull || assignment.ReleaseSetID != plan.Parent.ArtifactID ||
		assignment.ArtifactReleaseID != plan.Parent.ReleaseID || assignment.FencingToken != plan.Parent.FencingToken ||
		assignment.ArtifactID != child.ID || assignment.ContentHash != child.ContentHash ||
		assignment.ExpectedGeneration != child.Generation || assignment.GenerationSequence != child.GenerationSequence ||
		assignment.ExpectedConsumerSetID == "" || assignment.Revision <= 0 {
		return out, errAppVersionPlan
	}
	return AppVersionSelection{
		Parent:  plan.Parent,
		ChildID: child.ID, ChildDigest: child.ContentHash, ChildKind: child.ArtifactKind,
		ChildSequence: child.GenerationSequence, ChildGeneration: child.Generation,
		ExpectedSet: assignment.ExpectedConsumerSetID, ExpectedRevision: assignment.Revision,
		Member: who.ConsumerID(), Component: who.Component, Node: who.NodeID, Group: group,
	}, nil
}

func (p AppVersionSelection) forPlan(a model.PlatformArtifact, predecessor AppVersionSelectionCursor, plan AppVersionPlan,
	fence int64, selected, until, now time.Time) (AppVersionSelection, error) {
	if a.ID != "app-version-plan:"+a.ContentHash ||
		fence <= 0 || predecessor.Fence != fence-1 || predecessor.Fence != 0 && !platformproducer.ValidDigest(predecessor.Decision) ||
		(predecessor.Fence == 0 && predecessor.Decision != "") ||
		selected.IsZero() || selected.Before(plan.ObservedAt) || selected.After(now) ||
		!until.After(now) || until.After(plan.ExpiresAt) {
		return AppVersionSelection{}, errAppVersionPlan
	}
	p.PlanID, p.PlanDigest, p.Fence, p.Previous = a.ID, a.ContentHash, fence, predecessor.Decision
	p.SelectedAt, p.ExpiresAt = selected, until
	return p, nil
}

func appVersionSelectionScope(plan AppVersionPlan, receiver AppVersionSelection) model.PlatformArtifactScope {
	return model.PlatformArtifactScope{
		ScopeType: "app-version-recipient", Key: pc.GlobalScopeKey, TenantID: plan.Policy.TenantID,
		AppID: plan.Policy.AppID, NodeID: receiver.Node, EdgeGroupID: receiver.Group,
	}
}

// SignAppVersionSelection is the wire constructor. The publisher must invoke
// it only with an already selected fence/predecessor from its serving ledger,
// not just because a shadow plan could be calculated.
func SignAppVersionSelection(a model.PlatformArtifact, base AppVersionBase,
	who platformcontrol.PlatformComponentIdentityClaims, assignment model.PlatformConsumerAssignment, group string,
	tenant, app string, revision int64, predecessor AppVersionSelectionCursor,
	selected, until, now time.Time, keys bundleauth.Keyring) (model.PlatformArtifact, error) {
	plan, _, err := VerifyAppVersionPlan(a, base, tenant, app, revision, keys, now)
	if err != nil {
		return model.PlatformArtifact{}, err
	}
	p, err := appVersionSelectionFor(plan, base, who, assignment, group)
	if err != nil || predecessor.Fence == int64(1<<63-1) {
		return model.PlatformArtifact{}, errAppVersionPlan
	}
	p, err = p.forPlan(a, predecessor, plan, predecessor.Fence+1, selected, until, now)
	if err != nil {
		return model.PlatformArtifact{}, err
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return model.PlatformArtifact{}, err
	}
	var body map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err = dec.Decode(&body); err != nil {
		return model.PlatformArtifact{}, err
	}
	digest, err := pc.Digest(body)
	if err != nil {
		return model.PlatformArtifact{}, err
	}
	return platformsafety.SignPlatformArtifact(model.PlatformArtifact{
		ID: "app-version-selection:" + digest, ArtifactKind: AppVersionSelectionKind, SchemaVersion: model.PlatformArtifactSchemaVersionV1,
		Scope: appVersionSelectionScope(plan, p), ScopeKey: pc.GlobalScopeKey,
		Generation: digest, GenerationSequence: p.Fence, Status: model.PlatformArtifactStatusValidated,
		Content: body, ContentHash: digest, CreatedAt: selected, UpdatedAt: selected,
	}, keys)
}

// VerifyAppVersionSelection verifies a new next selection or an exact repeat.
// It never grants a forward fence on a gap, even for a valid plan.
func VerifyAppVersionSelection(selection, a model.PlatformArtifact, base AppVersionBase,
	who platformcontrol.PlatformComponentIdentityClaims, assignment model.PlatformConsumerAssignment, group string,
	tenant, app string, revision int64, cursor AppVersionSelectionCursor,
	keys bundleauth.Keyring, now time.Time) (AppVersionSelection, pc.AppVersionProofPlan, error) {
	var empty AppVersionSelection
	var noPlan pc.AppVersionProofPlan
	plan, proofs, err := VerifyAppVersionPlan(a, base, tenant, app, revision, keys, now)
	if err != nil {
		return empty, noPlan, err
	}
	if selection.ArtifactKind != AppVersionSelectionKind || selection.ScopeKey != pc.GlobalScopeKey ||
		selection.ID != "app-version-selection:"+selection.ContentHash || selection.Generation != selection.ContentHash ||
		selection.Status != model.PlatformArtifactStatusValidated || !platformsafety.EvaluateArtifactIntegrity(selection, keys).Pass {
		return empty, noPlan, errAppVersionPlan
	}
	raw, err := json.Marshal(selection.Content)
	if err != nil || len(raw) > 16<<10 {
		return empty, noPlan, errAppVersionPlan
	}
	var received AppVersionSelection
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&received) != nil || d.Decode(&struct{}{}) != io.EOF ||
		received.Fence <= 0 || selection.GenerationSequence != received.Fence || cursor.Fence < 0 ||
		(cursor.Fence == 0) != (cursor.Decision == "") ||
		cursor.Decision != "" && !platformproducer.ValidDigest(cursor.Decision) {
		return empty, noPlan, errAppVersionPlan
	}
	switch {
	case received.Fence == cursor.Fence && selection.ContentHash == cursor.Decision:
		// Reopen an exact checkpoint without changing its signed expiry.
	case received.Fence-1 == cursor.Fence && received.Previous == cursor.Decision:
	default:
		return empty, noPlan, errAppVersionPlan
	}
	projection, err := appVersionSelectionFor(plan, base, who, assignment, group)
	if err != nil {
		return empty, noPlan, err
	}
	predecessor := AppVersionSelectionCursor{Fence: received.Fence - 1, Decision: received.Previous}
	want, err := projection.forPlan(a, predecessor, plan, received.Fence, received.SelectedAt, received.ExpiresAt, now)
	if err != nil || want != received || selection.Scope != appVersionSelectionScope(plan, received) {
		return empty, noPlan, errAppVersionPlan
	}
	return received, proofs, nil
}
