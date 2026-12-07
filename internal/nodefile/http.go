package nodefile

import (
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	FileRoute        = "/internal/node-file/v1"
	maxEnvelopeBytes = 2 << 20 // Includes base64 overhead and the bounded grant.
	maxGrantBytes    = 8 << 10
	maxReceiptBytes  = 8 << 20
)

type FileEnvelope struct {
	Grant   []byte  `json:"grant"`
	Request Request `json:"request"`
	Data    []byte  `json:"data"` // null means absent; "" is a valid empty write
}

// FileHTTPServer is a fixed, private mTLS endpoint, not a general-purpose
// proxy. It verifies a distinctly named API peer before reading credentials
// or invoking the dispatcher. The dispatcher independently verifies the
// signed, expiring operation against the live workload and authorization.
func FileHTTPServer(tlsConfig *tls.Config, peerName string, dispatcher Dispatcher, parallel int) (*http.Server, error) {
	if tlsConfig == nil || tlsConfig.ClientAuth != tls.RequireAndVerifyClientCert || tlsConfig.ClientCAs == nil ||
		tlsConfig.GetConfigForClient != nil || peerName == "" || strings.ContainsAny(peerName, "* \t\r\n") ||
		dispatcher.Executor == nil || dispatcher.Authorizer.Authority == nil || parallel <= 0 || parallel > 64 {
		return nil, ErrUnauthorized
	}
	cfg := tlsConfig.Clone()
	cfg.MinVersion = tls.VersionTLS13
	cfg.SessionTicketsDisabled = true
	cfg.NextProtos = []string{"http/1.1"}
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	slots := make(chan struct{}, parallel)
	server := &http.Server{
		Handler: fileHandler(peerName, dispatcher, slots), TLSConfig: cfg, Protocols: protocols,
		ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 6 * time.Second, WriteTimeout: MaxGrantLifetime + 6*time.Second,
		IdleTimeout: 5 * time.Second, MaxHeaderBytes: 8 << 10,
	}
	// Enroll every new operation under the current peer identity; do not keep
	// a peer connection past certificate replacement or authority transitions.
	server.SetKeepAlivesEnabled(false)
	return server, nil
}

func fileHandler(peerName string, dispatcher Dispatcher, slots chan struct{}) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if !trustedFilePeer(r.TLS, peerName) {
			http.Error(w, "file peer not authorized", http.StatusForbidden)
			return
		}
		if r.RequestURI != FileRoute {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "file operation requires POST", http.StatusMethodNotAllowed)
			return
		}
		media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || media != "application/json" || r.Header.Get("Content-Encoding") != "" {
			http.Error(w, "expected an uncompressed file operation", http.StatusUnsupportedMediaType)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			http.Error(w, "file service busy before dispatch", http.StatusServiceUnavailable)
			return
		}
		var envelope FileEnvelope
		defer r.Body.Close()
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxEnvelopeBytes))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&envelope); err != nil || decoder.Decode(new(json.RawMessage)) != io.EOF ||
			len(envelope.Grant) == 0 || len(envelope.Grant) > maxGrantBytes {
			http.Error(w, "invalid file operation", http.StatusBadRequest)
			return
		}
		receipt, err := dispatcher.ExecutePayload(r.Context(), envelope.Grant, envelope.Request, envelope.Data)
		switch {
		case errors.Is(err, ErrUnauthorized):
			http.Error(w, "file operation not authorized", http.StatusForbidden)
		case errors.Is(err, ErrReadPathNotFound):
			http.Error(w, "file path not found", http.StatusNotFound)
		case errors.Is(err, ErrReadPathWrongKind):
			http.Error(w, "file path has the wrong kind", http.StatusUnprocessableEntity)
		case errors.Is(err, ErrGrantAlreadyClaimed), errors.Is(err, ErrOutcomeUnknown):
			http.Error(w, "file mutation outcome unknown; inspect the target", http.StatusConflict)
		case err != nil || len(receipt) > maxReceiptBytes:
			http.Error(w, "file operation receipt not available", http.StatusBadGateway)
		default:
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Length", strconv.Itoa(len(receipt)))
			_, _ = w.Write(receipt)
		}
	})
}

func trustedFilePeer(state *tls.ConnectionState, peerName string) bool {
	if state == nil || state.Version != tls.VersionTLS13 || len(state.VerifiedChains) == 0 ||
		len(state.PeerCertificates) == 0 {
		return false
	}
	for _, san := range state.PeerCertificates[0].DNSNames {
		if strings.EqualFold(san, peerName) {
			return true
		}
	}
	return false
}
