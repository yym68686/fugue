package routeartifact

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"slices"
	"strings"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	pc "fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
)

const AppVersionPlanKind = "app_version_plan_v1"
const appVersionPlanMaxBytes = 512 << 10
const appVersionPlanMaxLifetime = 10 * time.Minute

var errAppVersionPlan = errors.New("application version plan is not bound to the exact production predecessor")

// AppVersionPlan is immutable and must be independently selected for each
// recipient. A signature on this plan is not permission to apply it, evidence
// of consumer readiness, or a renewal of the signed full or its positive LKG.
type AppVersionPlan struct {
	Parent      model.PlatformPublicationPrecondition `json:"parent"`
	LKGID       string                                `json:"lkg_id"`
	LKGEvidence string                                `json:"lkg_evidence"`
	RouteDigest string                                `json:"route_artifact_digest"`
	DNSDigest   string                                `json:"dns_artifact_digest"`
	Revision    int64                                 `json:"policy_revision"`
	Runtime     string                                `json:"runtime_id"`
	Epoch       string                                `json:"deployment_generation"`
	Policy      pc.TrafficPolicyConstraint            `json:"policy"`
	Routes      []pc.CompiledRoute                    `json:"application_routes"`
	DNS         pc.AppVersionDNSDelta                 `json:"dns"`
	EdgeDigest  string                                `json:"edge_selection_digest"`
	ObservedAt  time.Time                             `json:"observed_at"`
	ExpiresAt   time.Time                             `json:"expires_at"`
}

// AppVersionBase contains the independently acquired full artifacts. The
// mutable full selection and current LKG must come from trusted transport.
// They must be rechecked under the publisher/consumer's actual authority.
type AppVersionBase struct {
	Parent, Route, DNS model.PlatformArtifact
	Release            model.PlatformArtifactRelease
	LKG                model.PlatformLKGSnapshot
	Intent             pc.PlatformIntent
}

func (p AppVersionPlan) scope() model.PlatformArtifactScope {
	return model.PlatformArtifactScope{ScopeType: "app-version-plan", Key: pc.GlobalScopeKey, TenantID: p.Policy.TenantID, AppID: p.Policy.AppID}
}

func (p AppVersionPlan) validateShape(now time.Time) error {
	if p.Revision < 1 || p.Policy.AppID == "" || p.Policy.TenantID == "" || p.Runtime == "" || p.Epoch == "" ||
		p.Parent.ArtifactID == "" || p.Parent.ReleaseID == "" || p.Parent.FencingToken < 1 || p.LKGID == "" ||
		p.ObservedAt.IsZero() || p.ObservedAt.After(now) || !p.ExpiresAt.After(now) ||
		p.ExpiresAt.After(p.ObservedAt.Add(appVersionPlanMaxLifetime)) || len(p.Routes) == 0 || len(p.Routes) > 32 ||
		len(p.DNS.Edits) == 0 {
		return errAppVersionPlan
	}
	for _, digest := range []string{p.Parent.ContentHash, p.LKGEvidence, p.RouteDigest, p.DNSDigest, p.DNS.BeforeDigest, p.DNS.AfterDigest, p.EdgeDigest} {
		if !platformproducer.ValidDigest(digest) {
			return errAppVersionPlan
		}
	}
	return nil
}

func appVersionParent(base AppVersionBase) model.PlatformPublicationPrecondition {
	return model.PlatformPublicationPrecondition{ArtifactID: base.Parent.ID, ContentHash: base.Parent.ContentHash, ReleaseID: base.Release.ID, FencingToken: base.Release.FencingToken}
}

func (p AppVersionPlan) replay(base AppVersionBase, keys bundleauth.Keyring, now time.Time) (pc.AppVersionProofPlan, error) {
	var empty pc.AppVersionProofPlan
	r, lkg, parent := base.Release, base.LKG, base.Parent
	if p.validateShape(now) != nil || p.Parent != appVersionParent(base) ||
		p.RouteDigest != base.Route.ContentHash || p.DNSDigest != base.DNS.ContentHash ||
		parent.ScopeKey != pc.GlobalScopeKey || parent.Status != model.PlatformArtifactStatusValidated ||
		r.Status != model.PlatformArtifactReleaseStatusActive || r.VerificationState != model.PlatformArtifactVerificationStateVerified ||
		r.ArtifactID != parent.ID || r.ArtifactKind != parent.ArtifactKind || r.ScopeKey != parent.ScopeKey ||
		r.Generation != parent.Generation || r.VerifiedLKGGeneration != parent.Generation ||
		r.ReleaseChannel != model.PlatformArtifactReleaseChannelFull || r.CanaryRuleRef != "" || r.OverrideMode != "" ||
		r.OverrideExpiresAt != nil || len(r.BypassedInvariants) != 0 ||
		lkg.ID != p.LKGID || lkg.VerificationEvidenceHash != p.LKGEvidence || lkg.VerifiedByReleaseID != r.ID ||
		p.ExpiresAt.After(lkg.ExpiresAt) || !platformsafety.EvaluatePlatformLKGSnapshot(lkg, parent, keys, now).Pass {
		return empty, errAppVersionPlan
	}
	if _, err := pc.ValidateReleaseComposition(parent); err != nil {
		return empty, errAppVersionPlan
	}
	var set pc.ReleaseSet
	raw, err := json.Marshal(parent.Content)
	if err != nil || json.Unmarshal(raw, &set) != nil || set.PublicationRole != "" ||
		set.SchemaVersion != pc.SchemaVersion || set.Scope != parent.ScopeKey || set.Generation != parent.Generation ||
		set.Lineage != pc.LineageFromArtifact(parent) {
		return empty, errAppVersionPlan
	}
	for kind, a := range map[string]model.PlatformArtifact{
		model.PlatformArtifactKindEdgeRouteBundle: base.Route, model.PlatformArtifactKindDNSAnswerBundle: base.DNS,
	} {
		i := slices.Index(set.ArtifactKinds, kind)
		if i < 0 || a.ArtifactKind != kind || a.ID != set.ArtifactIDs[i] || a.ScopeKey != parent.ScopeKey ||
			a.Status != model.PlatformArtifactStatusValidated || a.Metadata["release_set_generation"] != parent.Generation ||
			pc.LineageFromArtifact(a) != set.Lineage || !platformsafety.EvaluateArtifactIntegrity(a, keys).Pass {
			return empty, errAppVersionPlan
		}
	}
	dns, err := pc.DecodeDNSArtifact(base.DNS)
	if err != nil {
		return empty, err
	}
	var before []pc.CompiledRoute
	raw, err = json.Marshal(base.Route.Content["routes"])
	if err != nil || json.Unmarshal(raw, &before) != nil || len(before) > 10000 {
		return empty, errAppVersionPlan
	}
	before = slices.DeleteFunc(before, func(r pc.CompiledRoute) bool { return r.AppID != p.Policy.AppID || r.TenantID != p.Policy.TenantID })
	want, err := pc.PlanAppVersionProofs(base.Intent, base.Route, dns, p.Policy, p.Runtime, p.Epoch, before, p.Routes)
	if err != nil || want.DNSDelta == nil || !reflect.DeepEqual(*want.DNSDelta, p.DNS) {
		return empty, errAppVersionPlan
	}
	edge, err := pc.AppVersionEdgeSelectionDigest(want.Edge, p.Routes)
	if err != nil || edge != p.EdgeDigest {
		return empty, errAppVersionPlan
	}
	return want, nil
}

// SignAppVersionPlan signs only a plan that is independently reproducible
// from immutable ingress inputs. It performs no persistence or activation.
func SignAppVersionPlan(p AppVersionPlan, base AppVersionBase, keys bundleauth.Keyring, now time.Time) (model.PlatformArtifact, error) {
	if _, err := p.replay(base, keys, now); err != nil {
		return model.PlatformArtifact{}, err
	}
	raw, err := json.Marshal(p)
	if err != nil || len(raw) > appVersionPlanMaxBytes {
		return model.PlatformArtifact{}, errAppVersionPlan
	}
	var content map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err = dec.Decode(&content); err != nil {
		return model.PlatformArtifact{}, err
	}
	hash, err := pc.Digest(content)
	if err != nil {
		return model.PlatformArtifact{}, err
	}
	return platformsafety.SignPlatformArtifact(model.PlatformArtifact{
		ID: "app-version-plan:" + hash, ArtifactKind: AppVersionPlanKind, SchemaVersion: model.PlatformArtifactSchemaVersionV1,
		Scope: p.scope(), ScopeKey: pc.GlobalScopeKey, Generation: hash, GenerationSequence: p.Revision,
		Status: model.PlatformArtifactStatusValidated, ContentHash: hash, Content: content,
		CreatedAt: p.ObservedAt, UpdatedAt: p.ObservedAt,
	}, keys)
}

// VerifyAppVersionPlan checks the requested current policy revision and
// replays the exact signed program. A consumer still must verify the
// addressed assignment, its high-water fence and fresh public observations.
func VerifyAppVersionPlan(a model.PlatformArtifact, base AppVersionBase, tenant, app string, revision int64, keys bundleauth.Keyring, now time.Time) (AppVersionPlan, pc.AppVersionProofPlan, error) {
	var p AppVersionPlan
	var empty pc.AppVersionProofPlan
	if a.ArtifactKind != AppVersionPlanKind || a.ScopeKey != pc.GlobalScopeKey || a.Generation != a.ContentHash ||
		a.ID != "app-version-plan:"+a.ContentHash || a.Status != model.PlatformArtifactStatusValidated ||
		!platformsafety.EvaluateArtifactIntegrity(a, keys).Pass {
		return p, empty, errAppVersionPlan
	}
	raw, err := json.Marshal(a.Content)
	if err != nil || len(raw) > appVersionPlanMaxBytes {
		return p, empty, errAppVersionPlan
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if dec.Decode(&p) != nil || dec.Decode(&struct{}{}) != io.EOF || a.Scope != p.scope() ||
		p.Policy.TenantID != tenant || p.Policy.AppID != app || strings.TrimSpace(app) != app || strings.TrimSpace(tenant) != tenant ||
		p.Revision != revision || p.Revision != a.GenerationSequence {
		return AppVersionPlan{}, empty, errAppVersionPlan
	}
	projected, err := p.replay(base, keys, now)
	if err != nil {
		return AppVersionPlan{}, empty, err
	}
	return p, projected, nil
}
