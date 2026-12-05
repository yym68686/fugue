package nodefile

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"io"
	"strings"
	"time"
)

const grantDomain = "fugue.node-file.grant/v1\x00"

type grantStatement struct {
	Audience string  `json:"aud"`
	KeyID    string  `json:"kid"`
	Binding  Binding `json:"binding"`
}

// SignGrant serializes one exact operation already approved by the API's
// authorization boundary. The authority, not the caller, supplies the nonce
// and validity interval. Possession of a signing key is not client mTLS.
func SignGrant(priv ed25519.PrivateKey, keyID, audience string, b Binding, now time.Time, lifetime time.Duration) ([]byte, error) {
	if len(priv) != ed25519.PrivateKeySize || !validGrantIdentifier(keyID) || !validGrantIdentifier(audience) ||
		b.GrantID != "" || !b.IssuedAt.IsZero() || !b.ExpiresAt.IsZero() ||
		!validTarget(b.Target) || b.MountID == "" || !validRequest(b.Request, nil) ||
		now.IsZero() || lifetime <= 0 || lifetime > MaxGrantLifetime {
		return nil, ErrUnauthorized
	}
	var nonce [24]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	b.GrantID = base64.RawURLEncoding.EncodeToString(nonce[:])
	b.IssuedAt, b.ExpiresAt = now.UTC(), now.Add(lifetime).UTC()
	raw, err := json.Marshal(grantStatement{Audience: audience, KeyID: keyID, Binding: b})
	if err != nil {
		return nil, err
	}
	signature := ed25519.Sign(priv, append([]byte(grantDomain), raw...))
	credential := append([]byte(base64.RawURLEncoding.EncodeToString(raw)+"."), base64.RawURLEncoding.EncodeToString(signature)...)
	if len(credential) > maxGrantBytes {
		return nil, ErrUnauthorized
	}
	return credential, nil
}

// GrantVerifier authenticates one exact audience. It consults live key,
// revocation and binding policy before returning; cached success alone must
// not authorize dispatch. Use an immutable implementation of these hooks.
type GrantVerifier struct {
	Audience string
	Key      func(context.Context, string) (ed25519.PublicKey, error)
	Current  func(context.Context, Binding) (bool, error)
	Live     func(context.Context, Target, string) (Target, error)
}

func (v GrantVerifier) Verify(ctx context.Context, credential []byte) (Binding, error) {
	deny := func() (Binding, error) { return Binding{}, ErrUnauthorized }
	if ctx.Err() != nil || !validGrantIdentifier(v.Audience) || v.Key == nil || v.Current == nil ||
		len(credential) == 0 || len(credential) > maxGrantBytes {
		return deny()
	}
	statement, signature, ok := strings.Cut(string(credential), ".")
	if !ok {
		return deny()
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(statement)
	sig, sigErr := base64.RawURLEncoding.Strict().DecodeString(signature)
	if err != nil || sigErr != nil || len(sig) != ed25519.SignatureSize ||
		base64.RawURLEncoding.EncodeToString(raw) != statement || base64.RawURLEncoding.EncodeToString(sig) != signature {
		return deny()
	}
	var signed grantStatement
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&signed); err != nil || decoder.Decode(new(json.RawMessage)) != io.EOF ||
		signed.Audience != v.Audience || !validGrantIdentifier(signed.KeyID) {
		return deny()
	}
	canonical, err := json.Marshal(signed)
	if err != nil || !bytes.Equal(raw, canonical) {
		return deny()
	}
	b := signed.Binding
	nonce, err := base64.RawURLEncoding.DecodeString(b.GrantID)
	now := time.Now()
	if err != nil || len(nonce) != 24 || !validTarget(b.Target) || b.MountID == "" || !validRequest(b.Request, nil) ||
		b.IssuedAt.IsZero() || b.IssuedAt.After(now) || !b.ExpiresAt.After(now) || b.ExpiresAt.Sub(b.IssuedAt) > MaxGrantLifetime {
		return deny()
	}
	ctx, cancel := context.WithDeadline(ctx, b.ExpiresAt)
	defer cancel()
	key, err := v.Key(ctx, signed.KeyID)
	if err != nil || len(key) != ed25519.PublicKeySize || !ed25519.Verify(key, append([]byte(grantDomain), raw...), sig) {
		return deny()
	}
	active, err := v.Current(ctx, b)
	if err != nil || !active || ctx.Err() != nil || !b.ExpiresAt.After(time.Now()) {
		return deny()
	}
	return b, nil
}

func (v GrantVerifier) Lookup(ctx context.Context, target Target, mount string) (Target, error) {
	if v.Live == nil || ctx.Err() != nil {
		return Target{}, ErrUnauthorized
	}
	return v.Live(ctx, target, mount)
}

func validGrantIdentifier(s string) bool {
	if len(s) == 0 || len(s) > 253 {
		return false
	}
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '.' || r == '-' || r == '_') {
			return false
		}
	}
	return true
}
