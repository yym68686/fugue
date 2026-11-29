package artifactcontent

import (
	"math"
	"sync"
)

type platformSessionContent struct {
	content map[string]any
	bytes   int
}
type Session struct {
	mu     sync.Mutex
	values map[[32]byte]platformSessionContent
	bytes  int
}

func (s *Session) Owned(source Body) map[string]any {
	key := source.key
	s.mu.Lock()
	defer s.mu.Unlock()
	if prior, ok := s.values[key]; ok {
		// A caller-mutated map can never impersonate the newly read database
		// bytes, even when its declared ContentHash was left unchanged.
		if equalPlatformJSON(prior.content, source.content) {
			return prior.content
		}
		delete(s.values, key)
		s.bytes -= prior.bytes
	}
	owned := clonePlatformContent(source.content)
	size := source.bytes
	if source.fingerprintOK && len(s.values) < 32 && s.bytes+size <= 32<<20 {
		if s.values == nil {
			s.values = make(map[[32]byte]platformSessionContent)
		}
		s.values[key] = platformSessionContent{owned, size}
		s.bytes += size
	}
	return owned
}

// Compare the caller-owned graph with the private immutable decode of the
// actual current database bytes. Unlike re-fingerprinting, this needs neither
// key sorting nor hashing/copying strings on every request-local reuse. Mutable
// maps/slices are still visited, so a caller mutation cannot impersonate fresh
// content. Only native encoding/json values reach this ownership boundary.
func equalPlatformJSON(a, b any) bool {
	switch x := a.(type) {
	case map[string]any:
		y, ok := b.(map[string]any)
		if !ok || len(x) != len(y) || (x == nil) != (y == nil) {
			return false
		}
		for key, value := range x {
			other, exists := y[key]
			if !exists || !equalPlatformJSON(value, other) {
				return false
			}
		}
		return true
	case []any:
		y, ok := b.([]any)
		if !ok || len(x) != len(y) || (x == nil) != (y == nil) {
			return false
		}
		for i, value := range x {
			if !equalPlatformJSON(value, y[i]) {
				return false
			}
		}
		return true
	case string:
		y, ok := b.(string)
		return ok && x == y
	case float64:
		y, ok := b.(float64)
		return ok && math.Float64bits(x) == math.Float64bits(y)
	case bool:
		y, ok := b.(bool)
		return ok && x == y
	case nil:
		return b == nil
	default:
		return false
	}
}
