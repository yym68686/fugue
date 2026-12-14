package api

import (
	"errors"
	"fmt"
	"fugue/internal/kubestatus"
	"net/http"
	"testing"
)

func TestKubernetesHTTPStatusClassificationUsesTypedResponse(t *testing.T) {
	t.Parallel()

	wrapped := fmt.Errorf("read cluster resource: %w", kubestatus.New(http.StatusNotFound, errors.New("response body changed")))
	if !isKubeNotFound(wrapped) {
		t.Fatalf("wrapped HTTP 404 was not recognized: %v", wrapped)
	}
	if kubestatus.Code(wrapped) == http.StatusForbidden {
		t.Fatalf("HTTP 404 was classified as forbidden: %v", wrapped)
	}
	if isKubeNotFound(errors.New("an unrelated error mentions status=404")) {
		t.Fatal("error text alone must not establish an HTTP status")
	}
}
