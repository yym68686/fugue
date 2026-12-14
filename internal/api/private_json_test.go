package api

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestPrivateJSONPreservesChecksAndIsolatesBusyReaders(t *testing.T) {
	payload := model.RobustnessStatusResponse{Status: model.RobustnessStatus{
		BlockRollout: true, Checks: []model.RobustnessCheck{{Name: "blocked", Evidence: map[string]string{"proof": strings.Repeat("evidence", 1024)}}},
	}}
	var plain bytes.Buffer
	mustNoErr(t, json.NewEncoder(&plain).Encode(payload))
	for _, tc := range []struct {
		name        string
		accept      []string
		rangeHeader string
		busy        bool
		compressed  bool
	}{
		{name: "gzip", accept: []string{"gzip"}, compressed: true},
		{name: "missing"},
		{name: "excluded", accept: []string{"gzip;q=0"}},
		{name: "duplicate", accept: []string{"gzip", "gzip"}},
		{name: "range", accept: []string{"gzip"}, rangeHeader: "bytes=0-9"},
		{name: "busy", accept: []string{"gzip"}, busy: true},
		{name: "reused", accept: []string{"GZip"}, compressed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.busy {
				writer := <-robustnessWriters
				defer func() { robustnessWriters <- writer }()
				if len(signedDNSWriters) != cap(signedDNSWriters) {
					t.Fatal("administrative reader took a DNS writer")
				}
			}
			r := httptest.NewRequest(http.MethodGet, "/", nil)
			for _, value := range tc.accept {
				r.Header.Add("Accept-Encoding", value)
			}
			if tc.rangeHeader != "" {
				r.Header.Set("Range", tc.rangeHeader)
			}
			w := httptest.NewRecorder()
			robustnessWriters.write(w, r, payload)
			if w.Code != http.StatusOK || w.Header().Get("Cache-Control") != "private, no-store" || w.Header().Get("Vary") != "Accept-Encoding" || w.Header().Get("Content-Type") != "application/json" || w.Header().Get("ETag") != "" {
				t.Fatalf("unexpected representation: %d %v", w.Code, w.Header())
			}
			got := w.Body.Bytes()
			if tc.compressed {
				if w.Header().Get("Content-Encoding") != "gzip" || len(got) >= plain.Len() {
					t.Fatal("expected a smaller gzip response")
				}
				reader := testkit.Must(gzip.NewReader(w.Body))(t)
				got = testkit.Must(io.ReadAll(reader))(t)
				mustNoErr(t, reader.Close())
			} else if w.Header().Get("Content-Encoding") != "" {
				t.Fatal("unexpected encoding")
			}
			if !bytes.Equal(got, plain.Bytes()) {
				t.Fatal("representation changed the original checks")
			}
		})
	}
}

func TestRobustnessNegotiatesOnlyAuthorizedSuccessfulReads(t *testing.T) {
	_, s, tenant, admin, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	configureRobustnessTestPreflight(t, s)
	server := httptest.NewServer(s.Handler())
	defer server.Close()
	for _, path := range []string{"/v1/admin/robustness/status", "/v1/admin/robustness/check/app.example.test"} {
		for _, key := range []string{tenant, admin} {
			req := testkit.Must(http.NewRequest(http.MethodGet, server.URL+path, nil))(t)
			req.Host = "localhost"
			req.Header.Set("Authorization", "Bearer "+key)
			resp := testkit.Must(server.Client().Do(req))(t)
			data := testkit.Must(io.ReadAll(resp.Body))(t)
			mustNoErr(t, resp.Body.Close())
			if key == tenant {
				if resp.StatusCode != http.StatusForbidden || resp.Uncompressed {
					t.Fatalf("%s: expected plain 403, got %s", path, resp.Status)
				}
				continue
			}
			if resp.StatusCode != http.StatusOK || !resp.Uncompressed || resp.Header.Get("Cache-Control") != "private, no-store" {
				t.Fatalf("%s: expected private negotiated status, got %s %v", path, resp.Status, resp.Header)
			}
			var result model.RobustnessStatusResponse
			mustNoErr(t, json.Unmarshal(data, &result))
			if len(result.Status.Checks) == 0 || result.Status.GeneratedAt.IsZero() {
				t.Fatalf("%s: missing checks or evaluation time", path)
			}
		}
	}
}
