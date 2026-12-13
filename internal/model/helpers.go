package model

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"
)

func NewID(prefix string) string {
	return fmt.Sprintf("%s_%d_%s", prefix, time.Now().UTC().Unix(), randomHex(6))
}

func NewSecret(prefix string) string {
	return fmt.Sprintf("%s_%s_%s", prefix, randomHex(4), randomHex(16))
}

func HashSecret(secret string) string {
	sum := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(sum[:])
}

func SecretPrefix(secret string) string {
	parts := strings.Split(secret, "_")
	if len(parts) >= 3 {
		return parts[len(parts)-2]
	}
	if len(secret) <= 8 {
		return secret
	}
	return secret[:8]
}

func NormalizeScopes(scopes []string) []string {
	seen := make(map[string]struct{}, len(scopes))
	out := make([]string, 0, len(scopes))
	for _, scope := range scopes {
		scope = strings.TrimSpace(scope)
		if scope == "" {
			continue
		}
		if _, ok := seen[scope]; ok {
			continue
		}
		seen[scope] = struct{}{}
		out = append(out, scope)
	}
	return out
}

func Slugify(input string) string {
	if out := slugify(input); out != "" {
		return out
	}
	return "item"
}

func SlugifyOptional(input string) string {
	return slugify(input)
}

func DNS1035Label(input, fallbackPrefix string) string {
	name := slugify(input)
	prefix := slugify(fallbackPrefix)
	if prefix == "" || prefix[0] < 'a' || prefix[0] > 'z' {
		prefix = "app"
	}
	if name == "" {
		name = prefix
	}
	if name[0] < 'a' || name[0] > 'z' {
		name = prefix + "-" + name
	}
	if len(name) > 63 {
		name = strings.TrimRight(name[:63], "-")
	}
	if name == "" || name[0] < 'a' || name[0] > 'z' {
		return prefix
	}
	return name
}

// NormalizePostgresServiceName returns the canonical Kubernetes resource name
// used for a managed PostgreSQL service. Persisting this canonical form keeps
// store lookups, placement maps, and CloudNativePG API calls on the same key.
func NormalizePostgresServiceName(name, fallbackName string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		name = strings.TrimSpace(fallbackName)
	}
	return DNS1035Label(name, "postgres")
}

// NewPostgresClusterName limits new CloudNativePG identities. Persisted
// names must go through NormalizePostgresServiceName without shortening.
func NewPostgresClusterName(name, fallback string) string {
	if strings.TrimSpace(name) == "" {
		name = fallback
	}
	canonical := NormalizePostgresServiceName(name, "")
	if len(canonical) <= 50 {
		return canonical
	}
	sum := sha256.Sum256([]byte(slugify(name)))
	return strings.TrimRight(canonical[:37], "-") + "-" + hex.EncodeToString(sum[:6])
}

func slugify(input string) string {
	input = strings.ToLower(strings.TrimSpace(input))
	var b strings.Builder
	lastDash := false
	for _, r := range input {
		switch {
		case r >= 'a' && r <= 'z':
			b.WriteRune(r)
			lastDash = false
		case r >= '0' && r <= '9':
			b.WriteRune(r)
			lastDash = false
		default:
			if !lastDash && b.Len() > 0 {
				b.WriteByte('-')
				lastDash = true
			}
		}
	}
	return strings.Trim(b.String(), "-")
}

func randomHex(n int) string {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		panic(err)
	}
	return hex.EncodeToString(buf)
}
