package platformconfig

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"fugue/internal/model"
)

// AppVersionPublicationMetadata binds a candidate to one business revision,
// its exact predecessor, and an absolute, nonrenewable evidence deadline.
// Publication metadata is covered by the ReleaseSet signature, not by an
// operator-supplied runtime fact or a consumer acknowledgement.
const AppVersionPublicationMetadata = "app_version_publication_v1"

type AppVersionPublication struct {
	TenantID       string                                `json:"tenant_id"`
	AppID          string                                `json:"app_id"`
	Revision       int64                                 `json:"revision"`
	BusinessDigest string                                `json:"business_digest"`
	Predecessor    model.PlatformPublicationPrecondition `json:"predecessor"`
	LKGID          string                                `json:"lkg_id"`
	LKGEvidence    string                                `json:"lkg_evidence"`
	ValidUntil     time.Time                             `json:"valid_until"`
}

func (p AppVersionPublication) Encode() (string, error) {
	if p.TenantID == "" || p.AppID == "" || p.Revision < 1 || !validAppVersionDigest(p.BusinessDigest) ||
		p.Predecessor.ArtifactID == "" || p.Predecessor.ReleaseID == "" || p.Predecessor.FencingToken < 1 ||
		!validAppVersionDigest(p.Predecessor.ContentHash) || p.LKGID == "" || !validAppVersionDigest(p.LKGEvidence) || p.ValidUntil.IsZero() {
		return "", ErrAppVersionChangeNotIsolated
	}
	raw, err := json.Marshal(p)
	return string(raw), err
}

func validAppVersionDigest(value string) bool {
	if len(value) != 71 || !strings.HasPrefix(value, "sha256:") {
		return false
	}
	b, err := hex.DecodeString(value[7:])
	return err == nil && hex.EncodeToString(b) == value[7:]
}

func AppVersionPublicationFromArtifact(a model.PlatformArtifact) (*AppVersionPublication, error) {
	raw, exists := a.Metadata[AppVersionPublicationMetadata]
	if !exists {
		return nil, nil
	}
	var out AppVersionPublication
	if a.ArtifactKind != model.PlatformArtifactKindReleaseSet || a.ScopeKey != GlobalScopeKey || len(raw) > 4096 || json.Unmarshal([]byte(raw), &out) != nil {
		return nil, fmt.Errorf("application version publication binding invalid")
	}
	canonical, err := out.Encode()
	if err != nil || strings.TrimSpace(raw) != canonical {
		return nil, fmt.Errorf("application version publication binding invalid")
	}
	return &out, nil
}

// The parent has already been authenticated by the executable consumer.
// Both Edge and dynamic DNS derive this exact field from that same parent.
func BindAppVersionEvidenceDeadline(parent model.PlatformArtifact, b *model.TrafficReleaseBinding) error {
	p, err := AppVersionPublicationFromArtifact(parent)
	if err == nil && p != nil {
		b.EvidenceExpiresUnixUS = p.ValidUntil.UnixMicro()
	}
	return err
}
