package issuer

import (
	"crypto/tls"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"fugue/internal/observationdiagnostics"
)

// Server exposes enrollment and readiness and requires TLS on both paths.
// The serving key belongs to this endpoint; it is not the leaf-signing key.
func (i *Issuer) Server(address string) *http.Server {
	return &http.Server{
		Addr: address, Handler: i.handler(), MaxHeaderBytes: 40 << 10,
		ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 3 * time.Second,
		WriteTimeout: 6 * time.Second, IdleTimeout: 5 * time.Second,
		TLSConfig: &tls.Config{MinVersion: tls.VersionTLS13, SessionTicketsDisabled: true},
	}
}

func (i *Issuer) handler() http.Handler {
	// Bound concurrent reviews independently of the kube client rate limit.
	inflight := make(chan struct{}, 8)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.TLS == nil || r.URL.RawPath != "" || r.URL.RawQuery != "" || r.URL.ForceQuery {
			http.NotFound(w, r)
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/readyz" {
			mode := "issuer"
			if len(i.bindings) == 0 {
				mode = "deny-all"
			}
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			_, _ = io.WriteString(w, mode+"\n")
			return
		}
		if r.Method != http.MethodPost || r.URL.Path != observationdiagnostics.EnrollmentPath {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Content-Type") != observationdiagnostics.EnrollmentCSRType ||
			r.ContentLength < 1 || r.ContentLength > observationdiagnostics.EnrollmentCSRLimit {
			http.Error(w, "invalid certificate request", http.StatusBadRequest)
			return
		}
		auth := r.Header.Values("Authorization")
		if len(auth) != 1 || !strings.HasPrefix(auth[0], "Bearer ") ||
			len(auth[0]) > len("Bearer ")+observationdiagnostics.EnrollmentTokenLimit {
			http.Error(w, "credential request denied", http.StatusForbidden)
			return
		}
		select {
		case inflight <- struct{}{}:
			defer func() { <-inflight }()
		default:
			http.Error(w, "issuer unavailable", http.StatusServiceUnavailable)
			return
		}
		der, err := io.ReadAll(http.MaxBytesReader(w, r.Body, observationdiagnostics.EnrollmentCSRLimit))
		if err != nil || int64(len(der)) != r.ContentLength {
			http.Error(w, "invalid certificate request", http.StatusBadRequest)
			return
		}
		leaf, err := i.Issue(r.Context(), strings.TrimPrefix(auth[0], "Bearer "), der)
		switch {
		case errors.Is(err, ErrDenied):
			http.Error(w, "credential request denied", http.StatusForbidden)
		case err != nil:
			http.Error(w, "issuer unavailable", http.StatusServiceUnavailable)
		default:
			w.Header().Set("Content-Type", observationdiagnostics.EnrollmentLeafType)
			_, _ = w.Write(leaf)
		}
	})
}
