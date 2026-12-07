package artifactcontent

import (
	"bytes"
	"container/list"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sync"

	"fugue/internal/platformsafety"

	"golang.org/x/sync/singleflight"
)

// This caches JSON decoding, never an artifact's validity or authority. The key
// hashes the bytes just read from the database, not its claimed ContentHash.
// Status, signatures, trust, releases and expected membership are still read
// and checked by their existing paths on every request.
var platformContentDecodings = newPlatformContentCache(256<<20, 64)

func Decode(raw []byte) (map[string]any, error) {
	return platformContentDecodings.decode(raw)
}

// DecodeBody keys the body by its actual bytes. When the database supplies a
// transport digest, compare it before consulting or populating the cache.
func DecodeBody(raw, transportDigest []byte) (Body, error) {
	actual := sha256.Sum256(raw)
	if transportDigest != nil && !bytes.Equal(actual[:], transportDigest) {
		return Body{}, fmt.Errorf("platform artifact content transport digest mismatch")
	}
	return platformContentDecodings.decodeImmutable(raw, actual)
}

func Pin(digest [32]byte) (Body, bool) {
	return platformContentDecodings.getEntry(digest)
}

type platformContentCache struct {
	mu              sync.Mutex
	entries         map[[32]byte]*list.Element
	lru             *list.List
	bytes, maxBytes int
	maxEntries      int
	flights         singleflight.Group
}

type Body struct {
	key           [32]byte
	content       map[string]any
	canonicalHash string
	canonicalJSON []byte
	fingerprint   [32]byte
	bytes         int
	fingerprintOK bool
}

func (b Body) Present() bool { return b.content != nil }

func (b Body) Digest() [32]byte { return b.key }

func (b Body) Clone() map[string]any { return clonePlatformContent(b.content) }

// ReadOnlyView returns the cached immutable content map without deep cloning.
// Callers MUST treat the returned map and every nested container as strictly read-only.
func (b Body) ReadOnlyView() map[string]any { return b.content }

func decodeJSON(raw []byte) (map[string]any, error) {
	var content map[string]any
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	if err := json.Unmarshal(trimmed, &content); err != nil {
		return nil, fmt.Errorf("unmarshal json value: %w", err)
	}
	return content, nil
}

func newPlatformContentCache(maxBytes, maxEntries int) *platformContentCache {
	return &platformContentCache{entries: make(map[[32]byte]*list.Element), lru: list.New(), maxBytes: maxBytes, maxEntries: maxEntries}
}

func (c *platformContentCache) decode(raw []byte) (map[string]any, error) {
	if len(raw) < 1024 || len(raw) > 8<<20 || c.maxBytes <= 0 || c.maxEntries <= 0 {
		return decodeJSON(raw)
	}
	entry, err := c.decodeImmutable(raw, sha256.Sum256(raw))
	if err != nil {
		return nil, err
	}
	return clonePlatformContent(entry.content), nil
}

// decodeImmutable is internal to the cache: its containers must never escape
// to callers. Metadata belongs to these exact bytes and is calculated once.
// The caller must hash the actual raw bytes, never a declared artifact hash.
func (c *platformContentCache) decodeImmutable(raw []byte, key [32]byte) (Body, error) {
	// Small documents cost less to decode than to clone and manage. Huge
	// documents must not displace the entire working set or enter singleflight.
	if len(raw) < 1024 || len(raw) > 8<<20 || c.maxBytes <= 0 || c.maxEntries <= 0 {
		content, err := decodeJSON(raw)
		return newPlatformContentEntry(key, content), err
	}
	if entry, ok := c.getEntry(key); ok {
		return entry, nil
	}
	value, err, _ := c.flights.Do(string(key[:]), func() (any, error) {
		if entry, ok := c.getEntry(key); ok {
			return entry, nil
		}
		content, err := decodeJSON(raw)
		if err != nil {
			return nil, err
		}
		entry := newPlatformContentEntry(key, content)
		if content != nil {
			if c == platformContentDecodings {
				entry.canonicalHash = platformsafety.CanonicalContentHash(content)
			}
			c.putEntry(entry)
		}
		return entry, nil
	})
	if err != nil {
		return Body{}, err
	}
	return value.(Body), nil
}

func newPlatformContentEntry(key [32]byte, content map[string]any) Body {
	fp, ok := platformsafety.FingerprintArtifactContent(content)
	return Body{key: key, content: content, fingerprint: fp, bytes: 256 + platformContentSize(content), fingerprintOK: ok}
}

func (c *platformContentCache) getEntry(key [32]byte) (Body, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[key]
	if !ok {
		return Body{}, false
	}
	c.lru.MoveToFront(entry)
	return entry.Value.(Body), true
}

func (c *platformContentCache) putEntry(candidate Body) {
	key, size := candidate.key, candidate.bytes
	if size > c.maxBytes {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.entries[key]; ok {
		return
	}
	var evicted []map[string]any
	for c.bytes+size > c.maxBytes || len(c.entries) >= c.maxEntries {
		last := c.lru.Back()
		entry := last.Value.(Body)
		delete(c.entries, entry.key)
		c.bytes -= entry.bytes
		c.lru.Remove(last)
		if c == platformContentDecodings && entry.content != nil {
			evicted = append(evicted, entry.content)
		}
	}
	c.entries[key] = c.lru.PushFront(candidate)
	c.bytes += size
	if c == platformContentDecodings && candidate.content != nil && (candidate.canonicalHash != "" || candidate.fingerprintOK || len(candidate.canonicalJSON) > 0) {
		platformsafety.RegisterImmutableContentMetadata(candidate.content, candidate.canonicalHash, candidate.canonicalJSON, candidate.fingerprint, candidate.fingerprintOK)
	}
	for _, old := range evicted {
		platformsafety.UnregisterImmutableContentHash(old)
	}
}

func clonePlatformContent(content map[string]any) map[string]any {
	if content == nil {
		return nil
	}
	return clonePlatformJSON(content).(map[string]any)
}

func clonePlatformJSON(value any) any {
	switch v := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(v))
		for key, item := range v {
			out[key] = clonePlatformJSON(item)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = clonePlatformJSON(item)
		}
		return out
	default:
		// Only encoding/json output reaches this function: strings, numbers,
		// booleans and nil have no caller-mutable storage.
		return value
	}
}

// Conservative accounting includes decoded containers, keys and strings, not
// just wire length. The raw document is not retained by the cache.
func platformContentSize(value any) int {
	switch v := value.(type) {
	case map[string]any:
		size := 128 + 128*len(v)
		for key, item := range v {
			size += len(key) + platformContentSize(item)
		}
		return size
	case []any:
		size := 64 + 32*len(v)
		for _, item := range v {
			size += platformContentSize(item)
		}
		return size
	case string:
		return 32 + len(v)
	default:
		return 32
	}
}
