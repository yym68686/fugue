package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	controlCADvisorLimit = 6 << 20
	workerCADvisorLimit  = 16 << 20
)

func localKubeletMetrics(dir string, workerOnly bool) (http.Handler, error) {
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir || filepath.Dir(dir) == dir {
		return nil, errors.New("require a dedicated absolute kubelet credential directory")
	}
	root, err := os.ReadFile(filepath.Join(dir, "ca.crt"))
	roots := x509.NewCertPool()
	if err != nil || !roots.AppendCertsFromPEM(root) {
		return nil, errors.New("kubelet serving CA unavailable")
	}
	transport := &http.Transport{
		TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots},
		DialContext:           (&net.Dialer{Timeout: time.Second}).DialContext,
		ResponseHeaderTimeout: 3 * time.Second, DisableCompression: true,
		MaxConnsPerHost: 2, MaxIdleConns: 2, IdleConnTimeout: time.Minute,
	}
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	limit := int64(controlCADvisorLimit)
	if workerOnly {
		limit = workerCADvisorLimit
	}
	return kubeletMetricsHandler(client, "https://127.0.0.1:10250", filepath.Join(dir, "token"), limit, workerOnly), nil
}

func kubeletMetricsHandler(client *http.Client, base, tokenFile string, cadvisorLimit int64, workerOnly bool) http.Handler {
	type scrape struct {
		path  string
		limit int64
		slot  chan struct{}
	}
	scrapes := map[string]scrape{
		"/kubelet-metrics":  {"/metrics", 12 << 20, make(chan struct{}, 1)},
		"/kubelet-cadvisor": {"/metrics/cadvisor", cadvisorLimit, make(chan struct{}, 1)},
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		target, allowed := scrapes[r.RequestURI]
		if !allowed {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		select {
		case target.slot <- struct{}{}:
			defer func() { <-target.slot }()
		default:
			http.Error(w, "kubelet scrape busy", http.StatusServiceUnavailable)
			return
		}
		token, err := readProjectedToken(tokenFile)
		if err != nil {
			http.Error(w, "kubelet credentials unavailable", http.StatusBadGateway)
			return
		}
		req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, base+target.path, nil)
		if err != nil {
			http.Error(w, "invalid local kubelet endpoint", http.StatusInternalServerError)
			return
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Accept", "text/plain;version=0.0.4")
		resp, err := client.Do(req)
		if err != nil {
			http.Error(w, "local kubelet metrics unavailable", http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		writeNegotiatedMetrics(w, resp, target.limit, workerOnly, workerOnly && acceptsMetricsGzip(r.Header.Values("Accept-Encoding")))
	})
}

func acceptsMetricsGzip(values []string) bool {
	for _, value := range values {
		for encoding := range strings.SplitSeq(value, ",") {
			coding, parameters, hasParams := strings.Cut(encoding, ";")
			if !strings.EqualFold(strings.TrimSpace(coding), "gzip") {
				continue
			}
			if !hasParams {
				return true
			}
			key, quality, ok := strings.Cut(strings.TrimSpace(parameters), "=")
			q, err := strconv.ParseFloat(strings.TrimSpace(quality), 64)
			return ok && strings.EqualFold(strings.TrimSpace(key), "q") && err == nil && q > 0 && q <= 1
		}
	}
	return false
}

func readProjectedToken(path string) (string, error) {
	const limit = 8192
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, limit+1))
	token := strings.TrimSpace(string(raw))
	if err != nil || len(raw) > limit || token == "" || strings.ContainsAny(token, " \t\r\n") {
		return "", errors.New("invalid projected token")
	}
	return token, nil
}
