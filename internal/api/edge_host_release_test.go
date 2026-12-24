package api

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type packageTransport func(*http.Request) (*http.Response, error)

func (p packageTransport) RoundTrip(r *http.Request) (*http.Response, error) { return p(r) }

func TestEdgeHostReleaseBindsIssuerRevisionAssetAndContent(t *testing.T) {
	key, signer, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	revision := strings.Repeat("d", 40)
	const filename = "edge-host-linux-amd64.tar.gz"
	body := []byte("qualified bytes")
	descriptor := func(data []byte) hostAsset {
		sum := sha256.Sum256(data)
		return hostAsset{Digest: "sha256:" + hex.EncodeToString(sum[:]), Size: int64(len(data))}
	}
	encode := func(a any) []byte {
		b, e := json.Marshal(a)
		if e != nil {
			t.Fatal(e)
		}
		return b
	}
	for _, tc := range []struct {
		name string
		want int
	}{
		{"signed", 200}, {"other-revision", 503}, {"alternate-file", 404}, {"truncated", 503}, {"invalid-key", 503},
		{"unknown", 404}, {"wrong-hash", 503}, {"swapped-layer", 503}, {"malformed", 404}, {"no-redirect", 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := descriptor(body)
			assets := map[string]hostAsset{filename: d}
			rev := revision
			if tc.name == "other-revision" {
				rev = strings.Repeat("a", 40)
			}
			signed := encode(map[string]any{"schema": "fugue.edge-host-publication/v1", "revision": rev, "assets": assets})
			sig := ed25519.Sign(signer, append([]byte(hostPackageDomain), signed...))
			if tc.name == "invalid-key" {
				sig[0] ^= 1
			}
			config := encode(map[string]any{"statement": signed, "signature": hex.EncodeToString(sig)})
			c := descriptor(config)
			layer := d
			if tc.name == "swapped-layer" {
				layer = c
			}
			manifest := encode(map[string]any{"schemaVersion": 2, "config": c, "layers": []hostAsset{layer}})
			data := map[string][]byte{"manifests/" + revision: manifest, "blobs/" + c.Digest: config, "blobs/" + d.Digest: body}
			if tc.name == "truncated" {
				data["blobs/"+d.Digest] = body[1:]
			}
			if tc.name == "wrong-hash" {
				data["blobs/"+d.Digest] = bytes.Repeat([]byte{0}, len(body))
			}
			if tc.name == "unknown" {
				delete(data, "manifests/"+revision)
			}
			hits := 0
			tr := packageTransport(func(r *http.Request) (*http.Response, error) {
				hits++
				if r.Method != "GET" || r.Header.Get("Authorization") != "" || !strings.HasPrefix(r.URL.String(), hostPackageOrigin) {
					t.Fatalf("unexpected origin request %s", r.URL)
				}
				b, ok := data[strings.TrimPrefix(r.URL.String(), hostPackageOrigin)]
				code := http.StatusOK
				if !ok {
					code = http.StatusNotFound
				}
				if tc.name == "no-redirect" {
					code = http.StatusTemporaryRedirect
				}
				return &http.Response{StatusCode: code, Body: io.NopCloser(bytes.NewReader(b)), ContentLength: int64(len(b))}, nil
			})
			reader := hostReleaseReader{public: key, client: &http.Client{Transport: tr}}
			request := httptest.NewRequest("GET", "/", nil)
			request.Header.Set("Authorization", "Bearer synthetic")
			recorder := httptest.NewRecorder()
			name := filename
			if tc.name == "alternate-file" {
				name = "manifest.json"
			}
			if tc.name == "malformed" {
				name = "../manifest.json"
			}
			reader.serve(recorder, request, revision, name)
			if recorder.Code != tc.want {
				t.Fatalf("status %d want %d", recorder.Code, tc.want)
			}
			if tc.name == "malformed" && hits != 0 {
				t.Fatal("invalid name reached registry")
			}
			if tc.want == 200 {
				if !bytes.Equal(recorder.Body.Bytes(), body) || recorder.Header().Get("ETag") != "\""+d.Digest+"\"" {
					t.Fatal("different verified bytes")
				}
			} else if bytes.Contains(recorder.Body.Bytes(), body) {
				t.Fatal("released unverified data")
			}
		})
	}
}
