package workspaceworker

import (
	"testing"

	"fugue/internal/model"
)

func TestMultipartPlacementCommitment(t *testing.T) {
	backend := model.DataBackend{
		ID: "storage-fixture", Provider: "r2", Endpoint: "https://storage.example.test/root/",
		Bucket: "fixture-bucket", Prefix: "/workspace/",
	}
	const key = "blobs/fixture"
	want, err := multipartPlacementCommitment(backend, key)
	if err != nil || len(want) != 64 {
		t.Fatalf("invalid commitment length=%d: %v", len(want), err)
	}
	for name, mutate := range map[string]func(*model.DataBackend){
		"backend":  func(b *model.DataBackend) { b.ID += "-other" },
		"region":   func(b *model.DataBackend) { b.Region = "different-region" },
		"scheme":   func(b *model.DataBackend) { b.Endpoint = "http://storage.example.test/root/" },
		"endpoint": func(b *model.DataBackend) { b.Endpoint = "https://other.example.test/root/" },
		"path":     func(b *model.DataBackend) { b.Endpoint = "https://storage.example.test/Root/" },
		"bucket":   func(b *model.DataBackend) { b.Bucket += "-other" },
		"prefix":   func(b *model.DataBackend) { b.Prefix += "other/" },
	} {
		t.Run(name, func(t *testing.T) {
			other := backend
			mutate(&other)
			got, err := multipartPlacementCommitment(other, key)
			if err != nil || got == want {
				t.Fatalf("routing change was not distinguished: %v", err)
			}
		})
	}
	otherKey, err := multipartPlacementCommitment(backend, "blobs/other")
	if err != nil || otherKey == want {
		t.Fatalf("object key change was not distinguished: %v", err)
	}
	rotated := backend
	rotated.Provider, rotated.Prefix, rotated.Region = "cloudflare", "workspace", "auto"
	rotated.Credentials = model.DataBackendCredentials{AccessKeyID: "new-key", SecretAccessKey: "new-secret", Token: "new-token"}
	if got, err := multipartPlacementCommitment(rotated, key); err != nil || got != want {
		t.Fatalf("equivalent routing and credential rotation changed the commitment: %v", err)
	}
	for _, alias := range []string{"", ".", "../fixture", "/blobs/fixture", "blobs/../fixture", "blobs//fixture", "blobs/fixture/"} {
		if _, err := multipartPlacementCommitment(backend, alias); err == nil {
			t.Errorf("accepted unsafe or noncanonical key %q", alias)
		}
	}
	for _, endpoint := range []string{"/", "https://key:secret@storage.example.test", "https://storage.example.test?token=secret", "https://storage.example.test#secret"} {
		backend.Endpoint = endpoint
		if _, err := multipartPlacementCommitment(backend, key); err == nil {
			t.Error("accepted an endpoint with non-routing fields")
		}
	}
	backend.Endpoint, backend.Prefix = "https://storage.example.test", "../workspace"
	if _, err := multipartPlacementCommitment(backend, key); err == nil {
		t.Error("accepted a prefix outside the bucket root")
	}
}
