package nodefile

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fugue/internal/testkit"
	"io"
	"net/http"
	"strings"
	"testing"
)

type fileRoundTrip func(*http.Request) (*http.Response, error)

func (f fileRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestFileClientConstrainsPrivateTransport(t *testing.T) {
	const node = "node.fixture.invalid"
	cfg := &tls.Config{RootCAs: x509.NewCertPool(), Certificates: []tls.Certificate{{}}}
	for _, address := range []string{"8.8.8.8:8443", "0.0.0.0:8443", "node.fixture.invalid:8443", "127.0.0.1:0"} {
		if _, err := NewFileClient(address, node, cfg); !errors.Is(err, ErrUnauthorized) {
			t.Fatalf("accepted untrusted address %q: %v", address, err)
		}
	}
	c, err := NewFileClient("10.0.0.1:8443", node, cfg)
	testkit.NoErr(t, err)
	tr := c.client.Transport.(*http.Transport)
	testkit.Require(t, !(tr.Proxy != nil || !tr.DisableKeepAlives || tr.TLSClientConfig.ServerName != node ||
		tr.TLSClientConfig.MinVersion != tls.VersionTLS13 || !errors.Is(c.client.CheckRedirect(nil, nil), http.ErrUseLastResponse)), "unexpected transport boundary")
	for _, san := range []string{node, "*.fixture.invalid", "other.fixture.invalid"} {
		cert := &x509.Certificate{DNSNames: []string{san}}
		err := tr.TLSClientConfig.VerifyConnection(tls.ConnectionState{Version: tls.VersionTLS13,
			PeerCertificates: []*x509.Certificate{cert}, VerifiedChains: [][]*x509.Certificate{{cert}}})
		testkit.Requiref(t, (err == nil) == (san == node), "unexpected identity result for %s: %v", san, err)
	}
}

func TestFileClientRequiresCompleteReceiptWithoutReplayingMutation(t *testing.T) {
	_, request, _ := dispatchFixture(Mkdir)
	for _, tc := range []struct {
		name, body string
		status     int
		length     int64
		wire       error
		want       error
	}{
		{"complete", "proof", 200, 5, nil, nil},
		{"valid empty", "", 200, 0, nil, nil},
		{"truncated", "part", 200, 5, nil, ErrOutcomeUnknown},
		{"connection lost", "", 0, 0, io.ErrUnexpectedEOF, ErrOutcomeUnknown},
		{"ambiguous response", "", 502, 0, nil, ErrOutcomeUnknown},
		{"grant denied", "", 403, 0, nil, ErrUnauthorized},
		{"redirect refused", "", 307, 0, nil, ErrOutcomeUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			c := &FileClient{endpoint: "https://fixture.invalid" + FileRoute, client: &http.Client{
				CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
				Transport: fileRoundTrip(func(r *http.Request) (*http.Response, error) {
					calls++
					defer r.Body.Close()
					testkit.Require(t, !(r.Method != http.MethodPost || r.GetBody != nil || r.URL.Path != FileRoute), "file operation is not fixed or non-replayable")
					if tc.wire != nil {
						return nil, tc.wire
					}
					header := http.Header{"Content-Type": {"application/octet-stream"}}
					if tc.status == 307 {
						header.Set("Location", "https://other.fixture.invalid"+FileRoute)
					}
					return &http.Response{StatusCode: tc.status, Header: header, ContentLength: tc.length,
						Body: io.NopCloser(strings.NewReader(tc.body))}, nil
				}),
			}}
			out, err := c.Execute(t.Context(), FileEnvelope{Grant: []byte("fixture"), Request: request})
			testkit.Requiref(t, !(calls != 1 || !errors.Is(err, tc.want) || err != nil && out != nil || err == nil && string(out) != tc.body), "bad dispatch: calls=%d response=%q error=%v", calls, out, err)
		})
	}
}
