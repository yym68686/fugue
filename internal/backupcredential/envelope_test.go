package backupcredential

import (
	"bytes"
	"encoding/base64"
	"testing"

	"fugue/internal/model"
)

func TestCredentialEnvelopeIsBoundToStorageIdentity(t *testing.T) {
	envelope, err := New(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{1}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	binding := Binding{SecretID: "secret", TenantID: "tenant", BackendID: "backend", Revision: "first"}
	credentials := model.DataBackendCredentials{AccessKeyID: "access", SecretAccessKey: "secret-access", Token: "session"}
	sealed, err := envelope.Seal(binding, credentials)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := envelope.Open(binding, sealed); err != nil || got != credentials {
		t.Fatalf("credential round trip failed: %v", err)
	}
	for _, other := range []Binding{
		{SecretID: "other", TenantID: "tenant", BackendID: "backend", Revision: "first"},
		{SecretID: "secret", TenantID: "", BackendID: "backend", Revision: "first"},
		{SecretID: "secret", TenantID: "tenant", BackendID: "other", Revision: "first"},
		{SecretID: "secret", TenantID: "tenant", BackendID: "backend", Revision: "second"},
	} {
		if _, err := envelope.Open(other, sealed); err == nil {
			t.Fatalf("accepted different binding %+v", other)
		}
	}
	wrongKey, err := New(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{2}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wrongKey.Open(binding, sealed); err == nil {
		t.Fatal("accepted a different key")
	}
	if _, err := New("short"); err == nil {
		t.Fatal("accepted an invalid key")
	}
}
