package main

import (
	"bytes"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fugue/internal/testkit"
	"github.com/google/go-containerregistry/pkg/registry"
)

func TestObservedRegistryPreservesLocalAndNetworkResponses(t *testing.T) {
	for _, peer := range []string{"", "192.0.2.1:1000"} {
		request := httptestRequest(http.MethodHead, "/v2/sample/blobs/example", "", nil)
		request.RemoteAddr = peer
		cache := &imageCache{registry: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			testkit.Require(t, r == request, "observer replaced the request")
			w.Header().Set("Sample", "preserved")
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, "missing")
		})}
		response := httptest.NewRecorder()
		cache.serveObservedRegistry(response, request)
		testkit.Require(t, !(response.Code != http.StatusNotFound || response.Header().Get("Sample") != "preserved" || response.Body.String() != "missing"), "observer changed registry behavior")
	}
}

func TestRegistryReadLogsRetainFailuresAndWrites(t *testing.T) {
	var output bytes.Buffer
	logger := registryRequestLogger(log.New(&output, "", 0))
	for _, line := range []string{"GET /v2/sample/manifests/tag", "HEAD /v2/sample/blobs/sha256:abc"} {
		logger.Print(line)
	}
	testkit.Require(t, output.Len() == 0, "internal successful reads still produce logs")
	for _, line := range []string{"GET /v2/sample/manifests/missing 404 MANIFEST_UNKNOWN Unknown manifest", "PUT /v2/sample/manifests/tag", "unexpected warning"} {
		logger.Print(line)
		testkit.Requiref(t, strings.Contains(output.String(), line), "lost diagnostic %q", line)
	}
}

func TestEmbeddedRegistryLoggerMatchesActualSuccessAndErrorShapes(t *testing.T) {
	var output bytes.Buffer
	handler := registry.New(registry.Logger(registryRequestLogger(log.New(&output, "", 0))))
	ok := httptest.NewRecorder()
	handler.ServeHTTP(ok, httptestRequest("GET", "/v2/", "", nil))
	testkit.Require(t, !(ok.Code != 200 || output.Len() != 0), "successful local registry check logged or failed")
	missing := httptest.NewRecorder()
	handler.ServeHTTP(missing, httptestRequest("HEAD", "/v2/sample/manifests/missing", "", nil))
	testkit.Requiref(t, !(missing.Code != 404 || !strings.Contains(output.String(), "404 NAME_UNKNOWN")), "missing registry failure: %d %s", missing.Code, output.String())
}
