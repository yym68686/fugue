package workloadidentity

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
)

const (
	tokenPrefix      = "fugue_wk_"
	tokenV2          = "v2"
	ModeDisabled     = "disabled"
	ModeSelf         = "self"
	ModeChildManager = "child_manager"
)

var (
	ErrInvalidToken = errors.New("invalid workload identity token")
)

type Claims struct {
	Version    string `json:"v"`
	TenantID   string `json:"t"`
	ProjectID  string `json:"p"`
	AppID      string `json:"a,omitempty"`
	Generation string `json:"g"`
	Mode       string `json:"m"`
}

func Issue(signingKey string, claims Claims) (string, error) {
	signingKey = strings.TrimSpace(signingKey)
	claims.TenantID = strings.TrimSpace(claims.TenantID)
	claims.ProjectID = strings.TrimSpace(claims.ProjectID)
	claims.Version = tokenV2
	if signingKey == "" || !valid(claims) {
		return "", ErrInvalidToken
	}
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	payloadEncoded := base64.RawURLEncoding.EncodeToString(payload)
	sig := sign(signingKey, payloadEncoded)
	return tokenPrefix + payloadEncoded + "." + sig, nil
}

func Parse(signingKey, token string) (Claims, error) {
	signingKey = strings.TrimSpace(signingKey)
	token = strings.TrimSpace(token)
	if signingKey == "" || len(token) > 8192 || !IsToken(token) {
		return Claims{}, ErrInvalidToken
	}
	raw := strings.TrimPrefix(token, tokenPrefix)
	parts := strings.Split(raw, ".")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return Claims{}, ErrInvalidToken
	}
	payloadEncoded := parts[0]
	expected := sign(signingKey, payloadEncoded)
	if !hmac.Equal([]byte(expected), []byte(parts[1])) {
		return Claims{}, ErrInvalidToken
	}
	payload, err := base64.RawURLEncoding.DecodeString(payloadEncoded)
	if err != nil {
		return Claims{}, ErrInvalidToken
	}
	var claims Claims
	if err := json.Unmarshal(payload, &claims); err != nil {
		return Claims{}, ErrInvalidToken
	}
	if !valid(claims) {
		return Claims{}, ErrInvalidToken
	}
	return claims, nil
}

func IsToken(token string) bool {
	return strings.HasPrefix(token, tokenPrefix)
}

func valid(claims Claims) bool {
	return claims.Version == tokenV2 && claims.TenantID != "" && claims.ProjectID != "" && claims.AppID != "" &&
		claims.Generation != "" && (claims.Mode == ModeSelf || claims.Mode == ModeChildManager)
}

func sign(signingKey, payloadEncoded string) string {
	mac := hmac.New(sha256.New, []byte(signingKey))
	_, _ = mac.Write([]byte(payloadEncoded))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}
