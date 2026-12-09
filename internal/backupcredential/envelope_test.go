package backupcredential

import (
	"bytes"
	"encoding/base64"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestCredentialEnvelopeIsBoundToStorageIdentity(t *testing.T) {
	envelope := testkit.Must(New(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{1}, 32))))(t)
	binding := Binding{SecretID: "secret", TenantID: "tenant", BackendID: "backend", Revision: "first"}
	credentials := model.DataBackendCredentials{AccessKeyID: "access", SecretAccessKey: "secret-access", Token: "session"}
	sealed := testkit.Must(envelope.Seal(binding, credentials))(t)
	if got, err := envelope.Open(binding, sealed); err != nil || got != credentials {
		t.Fatalf("credential round trip failed: %v", err)
	}
	for _, other := range []Binding{
		{SecretID: "other", TenantID: "tenant", BackendID: "backend", Revision: "first"},
		{SecretID: "secret", TenantID: "", BackendID: "backend", Revision: "first"},
		{SecretID: "secret", TenantID: "tenant", BackendID: "other", Revision: "first"},
		{SecretID: "secret", TenantID: "tenant", BackendID: "backend", Revision: "second"},
	} {
		testkit.WantErrf(t, testkit.Err(envelope.Open(other, sealed)), "accepted different binding %+v", other)
	}
	wrongKey := testkit.Must(New(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{2}, 32))))(t)
	testkit.WantErr(t, testkit.Err(wrongKey.Open(binding, sealed)), "accepted a different key")
	testkit.WantErr(t, testkit.Err(New("short")), "accepted an invalid key")
}
