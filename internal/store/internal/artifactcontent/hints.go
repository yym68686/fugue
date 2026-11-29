package artifactcontent

import "sync"

// hints associate reader-local aliases with candidate wire digests. The
// current database body must still confirm an alias on every read.
type hints struct {
	mu     sync.Mutex
	digest map[string][32]byte
}

func (h *hints) lookup(alias string) ([32]byte, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	digest, exists := h.digest[alias]
	return digest, exists
}

func (h *hints) remember(alias string, body Body) {
	if !body.Present() {
		return
	}
	digest := body.Digest()
	if _, cached := Pin(digest); !cached {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.digest == nil {
		h.digest = make(map[string][32]byte)
	}
	if _, exists := h.digest[alias]; !exists && len(h.digest) >= 128 {
		for old := range h.digest {
			delete(h.digest, old)
			break
		}
	}
	h.digest[alias] = digest
}
