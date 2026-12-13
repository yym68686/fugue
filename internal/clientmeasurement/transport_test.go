package clientmeasurement

import (
	"context"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"fugue/internal/model"
)

func TestProbeNegotiatesAndVerifiesCompleteBody(t *testing.T) {
	report, _ := reportFixture(t)
	permit := report.Plan.Permits[0]
	encoded, _ := json.Marshal(report.Outcomes[0].Attestation)
	for _, tc := range []struct {
		name    string
		h2      bool
		failure string
	}{
		{"http2", true, ""}, {"http1 fallback", false, ""}, {"partial", true, "body"}, {"modified", true, "integrity"}, {"timeout", false, "body"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := Payload(permit.BodySeed)
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if (r.ProtoMajor == 2) != tc.h2 || r.Close || r.Header.Get("Accept-Encoding") != "identity" {
					t.Errorf("unexpected negotiation: %s close=%t", r.Proto, r.Close)
				}
				w.Header().Set("Content-Length", strconv.Itoa(BodyBytes))
				w.Header().Set(AttestationHeader, base64.RawURLEncoding.EncodeToString(encoded))
				switch tc.name {
				case "partial":
					payload = payload[:len(payload)-1]
				case "modified":
					payload[0] ^= 1
				case "timeout":
					_, _ = w.Write(payload[:1])
					w.(http.Flusher).Flush()
					<-r.Context().Done()
					return
				}
				_, _ = w.Write(payload)
			}))
			server.EnableHTTP2 = tc.h2
			server.StartTLS()
			defer server.Close()
			transport := probeTransport(permit)
			defer transport.CloseIdleConnections()
			if transport.TLSClientConfig.ServerName != permit.Hostname || transport.TLSClientConfig.InsecureSkipVerify || transport.Proxy != nil {
				t.Fatal("transport lost signed hostname or direct TLS verification")
			}
			transport.TLSClientConfig.RootCAs = x509.NewCertPool()
			transport.TLSClientConfig.RootCAs.AddCert(server.Certificate())
			transport.TLSClientConfig.ServerName = "example.com"
			transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
			}
			req, _ := http.NewRequest(http.MethodGet, server.URL, nil)
			req.Header.Set("Accept-Encoding", "identity")
			client := http.Client{Transport: transport, Timeout: 3 * time.Second}
			if tc.name == "timeout" {
				client.Timeout = 500 * time.Millisecond
			}
			result := model.EdgeClientProbeOutcome{StartedAt: time.Now(), AttemptID: permit.AttemptID}
			response, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			got := receiveProbeResponse(result, permit, response)
			if got.Failure != tc.failure || got.Attestation == nil || (tc.failure == "" && (got.BytesReceived != BodyBytes || got.BodySHA256 != permit.BodySHA256)) {
				t.Fatalf("got failure %q and %d bytes, want %q", got.Failure, got.BytesReceived, tc.failure)
			}
		})
	}
}
