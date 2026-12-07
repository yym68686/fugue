package nodefile

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"time"
)

var ErrNodeFileUnavailable = errors.New("node file service unavailable")

type FileClient struct {
	endpoint string
	client   *http.Client
}

// NewFileClient requires an explicit private target and exact verified node
// identity. Its short-lived connections never use ambient proxies and never
// follow redirects to another node or endpoint.
func NewFileClient(address, nodeName string, config *tls.Config) (*FileClient, error) {
	endpoint, err := netip.ParseAddrPort(address)
	if err != nil || endpoint.Port() == 0 || endpoint.Addr().Zone() != "" ||
		nodeName == "" || strings.ContainsAny(nodeName, "* \t\r\n") ||
		config == nil || config.RootCAs == nil || config.InsecureSkipVerify ||
		(len(config.Certificates) == 0 && config.GetClientCertificate == nil) {
		return nil, ErrUnauthorized
	}
	ip := endpoint.Addr().Unmap()
	if !ip.IsPrivate() && !ip.IsLoopback() && !netip.MustParsePrefix("100.64.0.0/10").Contains(ip) {
		return nil, ErrUnauthorized
	}
	cfg := config.Clone()
	cfg.ServerName = nodeName
	cfg.MinVersion = tls.VersionTLS13
	cfg.ClientSessionCache = nil
	cfg.NextProtos = []string{"http/1.1"}
	prior := cfg.VerifyConnection
	cfg.VerifyConnection = func(state tls.ConnectionState) error {
		if !trustedFilePeer(&state, nodeName) {
			return ErrUnauthorized
		}
		if prior != nil {
			return prior(state)
		}
		return nil
	}
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	transport := &http.Transport{
		DialContext:     (&net.Dialer{Timeout: 2 * time.Second}).DialContext,
		TLSClientConfig: cfg, TLSHandshakeTimeout: 2 * time.Second, Protocols: protocols,
		DisableKeepAlives: true, DisableCompression: true, MaxConnsPerHost: 16, MaxResponseHeaderBytes: 8 << 10,
		ResponseHeaderTimeout: MaxGrantLifetime,
	}
	client := &http.Client{
		Transport: transport, Timeout: MaxGrantLifetime + 3*time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &FileClient{endpoint: "https://" + endpoint.String() + FileRoute, client: client}, nil
}

func (c *FileClient) Execute(ctx context.Context, envelope FileEnvelope) ([]byte, error) {
	if c == nil || c.client == nil || len(envelope.Grant) == 0 || len(envelope.Grant) > maxGrantBytes ||
		len(envelope.Data) > MaxWriteBytes || ctx.Err() != nil {
		return nil, ErrUnauthorized
	}
	raw, err := json.Marshal(envelope)
	if err != nil || len(raw) > maxEnvelopeBytes {
		return nil, ErrUnauthorized
	}
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(raw))
	if err != nil {
		return nil, ErrUnauthorized
	}
	// A request body must not be replayable by a transport strategy.
	r.GetBody = nil
	r.Header.Set("Content-Type", "application/json")
	mutation := envelope.Request.Operation == Write || envelope.Request.Operation == Mkdir || envelope.Request.Operation == Remove
	unconfirmed := func() error {
		if mutation {
			return ErrOutcomeUnknown
		}
		return ErrNodeFileUnavailable
	}
	resp, err := c.client.Do(r)
	if err != nil {
		return nil, unconfirmed()
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusBadRequest, http.StatusForbidden:
		return nil, ErrUnauthorized
	case http.StatusNotFound:
		if !mutation {
			return nil, ErrReadPathNotFound
		}
		return nil, unconfirmed()
	case http.StatusUnprocessableEntity:
		if !mutation {
			return nil, ErrReadPathWrongKind
		}
		return nil, unconfirmed()
	case http.StatusConflict:
		return nil, ErrOutcomeUnknown
	case http.StatusOK:
		// Even a 2xx header may precede connection loss. Only the complete,
		// bounded receipt proves that the operation returned successfully.
		if resp.Header.Get("Content-Type") != "application/octet-stream" ||
			resp.Header.Get("Content-Encoding") != "" || resp.ContentLength < 0 || resp.ContentLength > maxReceiptBytes {
			return nil, unconfirmed()
		}
		result, err := io.ReadAll(io.LimitReader(resp.Body, maxReceiptBytes+1))
		if err != nil || int64(len(result)) != resp.ContentLength {
			return nil, unconfirmed()
		}
		return result, nil
	default:
		return nil, unconfirmed()
	}
}
