package platformsafety

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"hash"
	"math"
	"reflect"
	"sort"
	"sync"

	"golang.org/x/sync/singleflight"
)

// Cache only the pure canonical JSON hash, never an integrity verdict. Every
// lookup fingerprints the actual complete content tree; claimed hashes, IDs,
// pointer identity and mutable authority are not cache keys. Signatures and
// current trust are checked separately on every EvaluateArtifactIntegrity call.
var artifactContentHashes = newContentHashCache(256)

// immutableContentHashes stores precomputed canonical content hashes for
// private immutable maps owned by the artifact content cache that are only
// ever vended through strictly read-only views. Signatures, trust, schema,
// and claimed ContentHash equality are still verified on every call.
var immutableContentHashes = newImmutableHashRegistry()

type immutableContentEntry struct {
	canonicalHash string
	canonicalJSON []byte
	fingerprint   [32]byte
	fingerprintOK bool
}

type immutableHashRegistry struct {
	mu    sync.RWMutex
	byPtr map[uintptr]immutableContentEntry
}

func newImmutableHashRegistry() *immutableHashRegistry {
	return &immutableHashRegistry{byPtr: make(map[uintptr]immutableContentEntry)}
}

// CanonicalContentHash computes the canonical JSON content hash without touching
// the mutable fingerprint cache.
func CanonicalContentHash(content map[string]any) string {
	return canonicalArtifactContentHash(content)
}

// CanonicalContentJSONAndHash computes the deterministic encoding/json bytes and
// corresponding sha256 content hash in a single pass.
func CanonicalContentJSONAndHash(content map[string]any) ([]byte, string) {
	if content == nil {
		return nil, ""
	}
	payload, err := json.Marshal(content)
	if err != nil {
		return nil, ""
	}
	sum := sha256.Sum256(payload)
	return payload, "sha256:" + hex.EncodeToString(sum[:])
}

// RegisterImmutableContentHash binds a precomputed canonical JSON hash to a
// private immutable map owned by the content cache. Callers must call
// UnregisterImmutableContentHash when evicting that map from the cache, and
// must never mutate the registered map.
func RegisterImmutableContentHash(content map[string]any, digest string) {
	RegisterImmutableContentMetadata(content, digest, nil, [32]byte{}, false)
}

// RegisterImmutableContentMetadata binds precomputed canonical JSON hash,
// optional canonical JSON bytes, and typed-tree fingerprint metadata to a
// private immutable map owned by the content cache. Callers must unregister on
// eviction and never mutate the map.
func RegisterImmutableContentMetadata(content map[string]any, digest string, canonicalJSON []byte, fingerprint [32]byte, fingerprintOK bool) {
	if content == nil || (digest == "" && !fingerprintOK && len(canonicalJSON) == 0) {
		return
	}
	ptr := reflect.ValueOf(content).Pointer()
	immutableContentHashes.mu.Lock()
	immutableContentHashes.byPtr[ptr] = immutableContentEntry{
		canonicalHash: digest,
		canonicalJSON: canonicalJSON,
		fingerprint:   fingerprint,
		fingerprintOK: fingerprintOK,
	}
	immutableContentHashes.mu.Unlock()
}

// LookupImmutableContentJSON returns the precomputed deterministic encoding/json
// bytes for a private immutable map owned by the artifact content cache.
// Callers MUST treat the returned slice as strictly read-only.
func LookupImmutableContentJSON(content map[string]any) ([]byte, bool) {
	if content == nil {
		return nil, false
	}
	ptr := reflect.ValueOf(content).Pointer()
	immutableContentHashes.mu.RLock()
	entry, ok := immutableContentHashes.byPtr[ptr]
	immutableContentHashes.mu.RUnlock()
	if !ok || len(entry.canonicalJSON) == 0 {
		return nil, false
	}
	return entry.canonicalJSON, true
}

// UnregisterImmutableContentHash removes a previously registered immutable map
// pointer when it is evicted from the content cache.
func UnregisterImmutableContentHash(content map[string]any) {
	if content == nil {
		return
	}
	ptr := reflect.ValueOf(content).Pointer()
	immutableContentHashes.mu.Lock()
	delete(immutableContentHashes.byPtr, ptr)
	immutableContentHashes.mu.Unlock()
}

func lookupImmutableContentHash(content map[string]any) (string, bool) {
	if content == nil {
		return "", false
	}
	ptr := reflect.ValueOf(content).Pointer()
	immutableContentHashes.mu.RLock()
	entry, ok := immutableContentHashes.byPtr[ptr]
	immutableContentHashes.mu.RUnlock()
	return entry.canonicalHash, ok && entry.canonicalHash != ""
}

func lookupImmutableContentFingerprint(content map[string]any) ([32]byte, bool) {
	if content == nil {
		return [32]byte{}, false
	}
	ptr := reflect.ValueOf(content).Pointer()
	immutableContentHashes.mu.RLock()
	entry, ok := immutableContentHashes.byPtr[ptr]
	immutableContentHashes.mu.RUnlock()
	if !ok || !entry.fingerprintOK {
		return [32]byte{}, false
	}
	return entry.fingerprint, true
}

type contentHashCache struct {
	mu      sync.RWMutex
	values  map[[32]byte]string
	keys    [][32]byte
	next    int
	limit   int
	flights singleflight.Group
}

func newContentHashCache(limit int) *contentHashCache {
	return &contentHashCache{values: make(map[[32]byte]string), limit: limit}
}

func (c *contentHashCache) digest(content map[string]any) string {
	if content == nil {
		return canonicalArtifactContentHash(content)
	}
	if c == artifactContentHashes {
		if digest, ok := lookupImmutableContentHash(content); ok {
			return digest
		}
	}
	if c.limit <= 0 {
		return canonicalArtifactContentHash(content)
	}
	key, size, supported := fingerprintContent(content)
	if !supported || size < 4096 {
		return canonicalArtifactContentHash(content)
	}
	if digest := c.get(key); digest != "" {
		return digest
	}
	value, _, _ := c.flights.Do(string(key[:]), func() (any, error) {
		if digest := c.get(key); digest != "" {
			return digest, nil
		}
		digest := canonicalArtifactContentHash(content)
		if digest != "" {
			c.put(key, digest)
		}
		return digest, nil
	})
	return value.(string)
}

func (c *contentHashCache) get(key [32]byte) string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.values[key]
}

func (c *contentHashCache) put(key [32]byte, digest string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, found := c.values[key]; found {
		return
	}
	if len(c.keys) < c.limit {
		c.keys = append(c.keys, key)
	} else {
		delete(c.values, c.keys[c.next])
		c.keys[c.next] = key
		c.next = (c.next + 1) % c.limit
	}
	c.values[key] = digest
}

type contentFingerprinter struct {
	hash    hash.Hash
	writer  *bufio.Writer
	scratch [8]byte
	size    int
	keys    [256]string
	keyUsed int
}

var contentFingerprinters = sync.Pool{New: func() any {
	h := sha256.New()
	return &contentFingerprinter{hash: h, writer: bufio.NewWriterSize(h, 8192)}
}}

// FingerprintArtifactContent identifies the actual typed content tree for a
// caller-owned computation. It is not an artifact digest or an integrity
// verdict. Unsupported values must bypass reuse; callers must still check
// current signatures, trust, release selection and expected membership.
func FingerprintArtifactContent(content map[string]any) ([32]byte, bool) {
	if key, ok := lookupImmutableContentFingerprint(content); ok {
		return key, true
	}
	key, _, supported := fingerprintContent(content)
	return key, supported
}

func fingerprintContent(content map[string]any) ([32]byte, int, bool) {
	f := contentFingerprinters.Get().(*contentFingerprinter)
	f.hash.Reset()
	f.writer.Reset(f.hash)
	f.size = 0
	f.keyUsed = 0
	defer contentFingerprinters.Put(f)
	_, _ = f.writer.WriteString("fugue-json-tree/v1\x00")
	ok := f.value(content, 0)
	_ = f.writer.Flush() // SHA-256 writes cannot fail.
	var key [32]byte
	f.hash.Sum(key[:0])
	return key, f.size, ok
}

func (f *contentFingerprinter) number(n uint64) {
	binary.LittleEndian.PutUint64(f.scratch[:], n)
	_, _ = f.writer.Write(f.scratch[:])
}

func (f *contentFingerprinter) text(tag byte, value string) {
	_ = f.writer.WriteByte(tag)
	f.number(uint64(len(value)))
	_, _ = f.writer.WriteString(value)
	f.size += len(value)
}

// The type tags, fixed-width lengths, sorted map keys and ordered arrays form
// an unambiguous encoding of JSON decoder values. This fingerprint is NOT the
// artifact hash or a new wire format. Distinct Go values that marshal to the
// same JSON may miss the cache, which is harmless. Unsupported/custom values
// and deep/cyclic structures always use encoding/json's original behavior.
func (f *contentFingerprinter) value(value any, depth int) bool {
	if depth > 128 {
		return false
	}
	f.size++
	switch v := value.(type) {
	case nil:
		_ = f.writer.WriteByte('n')
	case bool:
		if v {
			_ = f.writer.WriteByte('t')
		} else {
			_ = f.writer.WriteByte('f')
		}
	case string:
		f.text('s', v)
	case float64:
		_ = f.writer.WriteByte('d')
		f.number(math.Float64bits(v))
	case json.Number:
		f.text('j', string(v))
	case []any:
		if v == nil {
			_ = f.writer.WriteByte('z')
			return true
		}
		_ = f.writer.WriteByte('a')
		f.number(uint64(len(v)))
		for _, item := range v {
			if !f.value(item, depth+1) {
				return false
			}
		}
	case map[string]any:
		if v == nil {
			_ = f.writer.WriteByte('v')
			return true
		}
		_ = f.writer.WriteByte('m')
		f.number(uint64(len(v)))
		// Keep each parent's keys separate while visiting child maps. Large
		// maps use temporary storage, never growing the pooled workspace.
		mark := f.keyUsed
		var keys []string
		if len(v) <= len(f.keys)-mark {
			keys = f.keys[mark : mark+len(v)]
			f.keyUsed += len(v)
		} else {
			keys = make([]string, len(v))
		}
		defer func() {
			clear(keys) // Do not retain caller strings through the pool.
			f.keyUsed = mark
		}()
		i := 0
		for key := range v {
			keys[i] = key
			i++
		}
		sort.Strings(keys)
		for _, key := range keys {
			f.text('k', key)
			if !f.value(v[key], depth+1) {
				return false
			}
		}
	default:
		return false
	}
	return true
}
