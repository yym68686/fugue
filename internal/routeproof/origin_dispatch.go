package routeproof

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"fugue/internal/model"
)

const (
	OriginDispatchAuthorizationHeader = "X-Fugue-Origin-Dispatch-Authorization"
	OriginDispatchHeader              = "X-Fugue-Origin-Dispatch-Proof"
	OriginDispatchMaxAge              = 2 * time.Minute
	OriginDispatchClockSkew           = 5 * time.Second
)

// OriginDispatchIdentity changes when an address, Service, release or logical
// target changes, but not when a grant for the exact same target renews.
func OriginDispatchIdentity(route model.EdgeRouteBinding, upstream model.EdgeRouteUpstream) string {
	if upstream.OriginBinding == nil {
		return ""
	}
	binding := *upstream.OriginBinding
	binding.IssuedAt, binding.ValidUntil = time.Time{}, time.Time{}
	raw, _ := json.Marshal(struct {
		Schema, Host, Path, Upstream string
		Binding                      model.EdgeOriginServiceBinding
	}{"fugue.edge.origin-dispatch/v1", strings.ToLower(strings.TrimSuffix(route.Hostname, ".")), model.NormalizeAppRoutePathPrefix(route.PathPrefix), upstream.UpstreamURL, binding})
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// Passive dispatch timing is private. The normal public route probe must not
// reveal whether this application recently received business traffic.
func OriginDispatchAuthorization(key, nonce, host, path string) string {
	if len(key) < 32 || !ValidNonce(nonce) {
		return ""
	}
	mac := hmac.New(sha256.New, []byte(key))
	mac.Write([]byte("fugue.edge.origin-dispatch-probe/v1\x00" + nonce + "\x00" +
		strings.ToLower(strings.TrimSuffix(host, ".")) + "\x00" + path))
	return hex.EncodeToString(mac.Sum(nil))
}

func ValidOriginDispatchAuthorization(key, nonce, host, path, actual string) bool {
	expected := OriginDispatchAuthorization(key, nonce, host, path)
	return expected != "" && hmac.Equal([]byte(expected), []byte(actual))
}

type OriginDispatch struct {
	Identity   string
	ObservedAt time.Time
}

func (p OriginDispatch) Valid(now, since time.Time) bool {
	sum, ok := strings.CutPrefix(p.Identity, "sha256:")
	decoded, err := hex.DecodeString(sum)
	return ok && err == nil && len(decoded) == sha256.Size && sum == strings.ToLower(sum) &&
		!p.ObservedAt.IsZero() && !p.ObservedAt.Before(since) &&
		p.ObservedAt.After(now.Add(-OriginDispatchMaxAge)) && !p.ObservedAt.After(now.Add(OriginDispatchClockSkew))
}
