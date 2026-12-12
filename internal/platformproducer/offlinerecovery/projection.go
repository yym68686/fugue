package offlinerecovery

import (
	"bytes"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"io"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformproducer"
)

const routeProjectionSchema = "fugue.route-recovery-projection/v1"
const maxRouteProjectionBytes = 256 << 10

// ReleaseBinding names a specific active policy decision and its two verified
// inputs. The reader must obtain it from the current lane, independently of
// the signed body, so a still-valid signature cannot replay a superseded plan.
type ReleaseBinding struct {
	ReleaseID          string `json:"release_id"`
	ReleaseVersion     int64  `json:"release_version"`
	ReleaseFence       int64  `json:"release_fence"`
	PolicyID           string `json:"policy_id"`
	PolicyDigest       string `json:"policy_digest"`
	DNSPolicyDigest    string `json:"dns_policy_digest"`
	StaticIntentDigest string `json:"static_intent_digest"`
}

type RouteProjection struct {
	Schema     string                         `json:"schema"`
	Binding    ReleaseBinding                 `json:"binding"`
	IssuedAt   time.Time                      `json:"issued_at"`
	RouteHolds []platformproducer.OfflineEdge `json:"route_holds"`
	RouteKeys  []string                       `json:"route_keys,omitempty"`
}

var errProjection = errors.New("invalid verified route recovery projection")

// SignRouteProjection runs on the trusted input side. It signs only the same
// route-only scheduling input the API uses; it never exports the artifact
// HMAC key, route origins, capacity authorization, or compiled configuration.
func SignRouteProjection(private ed25519.PrivateKey, now time.Time, release model.PlatformArtifactRelease,
	gate, dns, static model.PlatformArtifact, verify func(model.PlatformArtifact) bool) ([]byte, []byte, error) {
	if len(private) != ed25519.PrivateKeySize {
		return nil, nil, errProjection
	}
	body, err := RouteProjectionBody(now, release, gate, dns, static, verify)
	if err != nil {
		return nil, nil, err
	}
	return body, ed25519.Sign(private, projectionMessage(body)), nil
}

// RouteProjectionBody derives the canonical route-only input. The installer
// uses it to verify what was signed without having access to the signing key.
func RouteProjectionBody(now time.Time, release model.PlatformArtifactRelease,
	gate, dns, static model.PlatformArtifact, verify func(model.PlatformArtifact) bool) ([]byte, error) {
	if verify == nil || release.ID == "" ||
		release.ArtifactID != gate.ID || release.ArtifactKind != model.PlatformArtifactKindPolicySnapshot ||
		release.ScopeKey != platformproducer.Scope || release.ReleaseChannel != "shadow" ||
		release.Status != model.PlatformArtifactReleaseStatusActive || release.Generation != gate.Generation {
		return nil, errProjection
	}
	for _, artifact := range []model.PlatformArtifact{gate, dns, static} {
		if artifact.Status != model.PlatformArtifactStatusValidated || !verify(artifact) {
			return nil, errProjection
		}
	}
	policy, err := platformproducer.Decode(gate)
	if err != nil || policy.TargetScope != "global" || policy.DNSPolicyArtifactID == "" ||
		dns.ID != policy.DNSPolicyArtifactID || dns.ContentHash != policy.DNSPolicyDigest ||
		static.ID != policy.StaticIntentArtifactID || static.ContentHash != policy.StaticIntentDigest {
		return nil, errProjection
	}
	input, err := platformproducer.DecodeStaticIntent(static)
	if err != nil {
		return nil, err
	}
	projection := RouteProjection{Schema: routeProjectionSchema, Binding: ReleaseBinding{
		ReleaseID: release.ID, ReleaseVersion: release.Version, ReleaseFence: release.FencingToken,
		PolicyID: gate.ID, PolicyDigest: gate.ContentHash, DNSPolicyDigest: dns.ContentHash, StaticIntentDigest: static.ContentHash,
	}, IssuedAt: now.UTC()}
	if policy.Mode != "paused" && dns.Content["offline_edges"] != nil {
		pinned, err := platformproducer.DecodeProjectionPolicy(dns, input.Consumers, policy.HostedZoneTemplates)
		if err != nil {
			return nil, err
		}
		projection.RouteHolds, err = authorizedHolds(pinned.OfflineEdges, input.Routes, true)
		if err != nil {
			return nil, err
		}
		for _, hold := range projection.RouteHolds {
			projection.RouteKeys = append(projection.RouteKeys, platformproducer.OfflineRecoveryDigest(hold))
		}
	}
	if err := projection.validate(now, projection.Binding); err != nil {
		return nil, err
	}
	body, err := json.Marshal(projection)
	if err != nil || len(body) > maxRouteProjectionBytes {
		return nil, errProjection
	}
	return body, nil
}

func VerifyRouteProjection(public ed25519.PublicKey, now time.Time, current ReleaseBinding, body, signature []byte) (RouteProjection, error) {
	var projection RouteProjection
	if len(body) == 0 || len(body) > maxRouteProjectionBytes || len(public) != ed25519.PublicKeySize ||
		len(signature) != ed25519.SignatureSize || !ed25519.Verify(public, projectionMessage(body), signature) {
		return projection, errProjection
	}
	d := json.NewDecoder(bytes.NewReader(body))
	d.DisallowUnknownFields()
	if d.Decode(&projection) != nil || d.Decode(new(any)) != io.EOF || projection.validate(now, current) != nil {
		return RouteProjection{}, errProjection
	}
	canonical, err := json.Marshal(projection)
	if err != nil || !bytes.Equal(body, canonical) {
		return RouteProjection{}, errProjection
	}
	return projection, nil
}

func (p RouteProjection) validate(now time.Time, current ReleaseBinding) error {
	b := p.Binding
	if p.Schema != routeProjectionSchema || b != current || len(b.ReleaseID) < 1 || len(b.ReleaseID) > 128 ||
		len(b.PolicyID) < 1 || len(b.PolicyID) > 128 || b.ReleaseVersion < 1 || b.ReleaseFence < 1 ||
		!platformproducer.ValidDigest(b.PolicyDigest) || !platformproducer.ValidDigest(b.DNSPolicyDigest) || !platformproducer.ValidDigest(b.StaticIntentDigest) ||
		p.IssuedAt.IsZero() || p.IssuedAt.After(now) ||
		platformproducer.ValidateOfflineEdges(p.RouteHolds) != nil {
		return errProjection
	}
	if p.RouteKeys != nil && len(p.RouteKeys) != len(p.RouteHolds) {
		return errProjection
	}
	for i, hold := range p.RouteHolds {
		if hold.Recovery == nil || !hold.Recovery.PassiveSince.IsZero() || hold.Recovery.Capacity != nil ||
			p.RouteKeys != nil && p.RouteKeys[i] != platformproducer.OfflineRecoveryDigest(hold) {
			return errProjection
		}
	}
	return nil
}

func projectionMessage(body []byte) []byte {
	return append([]byte(routeProjectionSchema+"\x00"), body...)
}
