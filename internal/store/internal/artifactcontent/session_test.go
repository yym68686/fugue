package artifactcontent

import (
	"crypto/sha256"
	"encoding/json"
	"fugue/internal/testkit"
	"math"
	"reflect"
	"strings"
	"testing"
)

func TestPlatformSessionComparisonDetectsEveryNativeMutation(t *testing.T) {
	for name, change := range map[string]func(map[string]any){
		"missing-null": func(m map[string]any) { delete(m, "null") },
		"signed-zero":  func(m map[string]any) { m["number"] = math.Copysign(0, -1) },
		"type":         func(m map[string]any) { m["number"] = "0" },
		"nested-slice": func(m map[string]any) { m["nested"].([]any)[0] = false },
		"extra-null":   func(m map[string]any) { m["extra"] = nil },
	} {
		t.Run(name, func(t *testing.T) {
			source := map[string]any{"null": nil, "number": float64(0), "nested": []any{true}}
			raw, _ := json.Marshal(source)
			entry := newPlatformContentEntry(sha256.Sum256(raw), source)
			var session Session
			first := session.Owned(entry)
			change(first)
			repaired := session.Owned(entry)
			testkit.Require(t, !(!reflect.DeepEqual(repaired, source) || reflect.ValueOf(first).Pointer() == reflect.ValueOf(repaired).Pointer()), "mutable graph impersonated the actual immutable body")
		})
	}
}

func TestPlatformReadSessionIsolatesRequestsAndRejectsMutation(t *testing.T) {
	raw := contentCacheFixture("session")
	source, _ := decodeJSON(raw)
	key := sha256.Sum256(raw)
	var session Session
	first := session.Owned(newPlatformContentEntry(key, source))
	second := session.Owned(newPlatformContentEntry(key, source))
	testkit.Require(t, reflect.ValueOf(first).Pointer() == reflect.ValueOf(second).Pointer(), "unchanged request body copied")
	var other Session
	testkit.Require(t, reflect.ValueOf(other.Owned(newPlatformContentEntry(key, source))).Pointer() != reflect.ValueOf(first).Pointer(), "body shared across requests")
	first["nested"].([]any)[0].(map[string]any)["enabled"] = false
	repaired := session.Owned(newPlatformContentEntry(key, source))
	testkit.Require(t, !(!reflect.DeepEqual(repaired, source) || reflect.ValueOf(repaired).Pointer() == reflect.ValueOf(first).Pointer()), "caller mutation passed fresh byte validation")
	testkit.Require(t, !(len(session.values) != 1 || session.bytes != 256+platformContentSize(source)), "replacement accounting incorrect")
	for i := 0; i < 50; i++ {
		session.Owned(newPlatformContentEntry(sha256.Sum256([]byte{byte(i)}), source))
	}
	testkit.Require(t, !(len(session.values) > 32 || session.bytes > 32<<20), "session unbounded")
}

func BenchmarkPlatformReadSession(b *testing.B) {
	source := map[string]any{}
	for i := 0; i < 2048; i++ {
		source[strings.Repeat("x", i%16)+string(rune(i+100))] = map[string]any{"nested": []any{"value", float64(i), true}}
	}
	raw, _ := json.Marshal(source)
	key := sha256.Sum256(raw)
	entry := newPlatformContentEntry(key, source)
	for _, shared := range []bool{false, true} {
		name := "clone"
		if shared {
			name = "request-reuse"
		}
		b.Run(name, func(b *testing.B) {
			var session Session
			session.Owned(entry)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if shared {
					session.Owned(entry)
				} else {
					clonePlatformContent(source)
				}
			}
		})
	}
}
