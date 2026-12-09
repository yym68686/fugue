package store

import (
	"crypto/sha256"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestDNSRouteSourceContentLengthMatchesWire(t *testing.T) {
	sizes := make(dnsRouteSourceContentSizes)
	first := model.PlatformArtifact{ID: "artifact", ContentHash: "untrusted-declared-hash", Content: map[string]any{"nested": map[string]any{"escaped": strings.Repeat("<>&\n\u2028é", 1024), "empty": []any{}, "number": float64(1e20)}}}
	second := first
	second.Metadata = map[string]string{"new": "envelope-only"}
	third := second
	third.Content = map[string]any{"nested": "changed body, same claimed digest"}
	for _, a := range []model.PlatformArtifact{first, second, third} {
		content, err := json.Marshal(a.Content)
		mustNoErr(t, err)
		want, err := json.Marshal(a)
		mustNoErr(t, err)
		n, err := sizes.encodedSize(a, sha256.Sum256(content))
		testkit.Requiref(t, !(err != nil || n != len(want)), "encoded size %d versus actual %d: %v", n, len(want), err)
	}
	testkit.Require(t, len(sizes) == 2, "changed envelope should reuse the content length, changed content must not")
	invalid := first
	invalid.CreatedAt = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
	content, _ := json.Marshal(invalid.Content)
	testkit.WantErr(t, testkit.Err(sizes.encodedSize(invalid, sha256.Sum256(content))), "cached content length masked invalid envelope")
}

func BenchmarkDNSRouteSourceContentLength(b *testing.B) {
	a := model.PlatformArtifact{ID: "bundle", Content: map[string]any{"body": strings.Repeat("route<&>\n", 1<<17)}}
	content, _ := json.Marshal(a.Content)
	digest := sha256.Sum256(content)
	b.Run("marshal-full", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			testkit.NoErr(b, testkit.Err(json.Marshal(a)))
		}
	})
	b.Run("known-content-fresh-envelope", func(b *testing.B) {
		sizes := make(dnsRouteSourceContentSizes)
		testkit.NoErr(b, testkit.Err(sizes.encodedSize(a, digest)))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			testkit.NoErr(b, testkit.Err(sizes.encodedSize(a, digest)))
		}
	})
}
