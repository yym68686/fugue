package api

import (
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"fugue/internal/httpx"
)

// The available writers bound both compression work and retained scratch.
// Keep administrative reads independent of signed DNS bundle delivery.
type privateJSONWriters chan *gzip.Writer

func newPrivateJSONWriters(count int) privateJSONWriters {
	writers := make(privateJSONWriters, count)
	for range count {
		z, _ := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
		writers <- z
	}
	return writers
}

func (writers privateJSONWriters) write(w http.ResponseWriter, r *http.Request, payload any) {
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Add("Vary", "Accept-Encoding")
	// Go's default transport opts in with a single gzip token. Preserve the
	// identity response for ranges, duplicates and complex preference lists.
	values := r.Header.Values("Accept-Encoding")
	if len(values) != 1 || !strings.EqualFold(strings.TrimSpace(values[0]), "gzip") || r.Header.Get("Range") != "" {
		httpx.WriteJSON(w, http.StatusOK, payload)
		return
	}
	var z *gzip.Writer
	select {
	case z = <-writers:
		z.Reset(w)
		defer func() {
			z.Reset(io.Discard)
			writers <- z
		}()
	default:
		httpx.WriteJSON(w, http.StatusOK, payload)
		return
	}
	if tag := w.Header().Get("ETag"); strings.HasPrefix(tag, "\"") {
		w.Header().Set("ETag", "W/"+tag)
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Encoding", "gzip")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(z).Encode(payload); err == nil {
		_ = z.Close()
	}
}
