package livediagnostics

import (
	"encoding/base64"
	"encoding/json"
	"testing"
)

func TestIndependentPublisherSignatureInteroperates(t *testing.T) {
	// The legacy Python publisher signed these exact test bytes with OpenSSL
	// using the public test seed 00 01 ... 1f. Keep verifying its wire format.
	const payload = `{"protocol":"fugue.diagnostics/v1","generation":1,"runner_image":"registry.example/diagnostics@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","policy":{"namespaces":["system-test"],"profiles":["cluster-read"],"service_account":"observer-test"},"probes":[{"id":"sample-test","image":"registry.example/diagnostics@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","profile":"cluster-read","target_types":["node"],"max_duration_seconds":30,"parameters":{},"config":{"collectors":[]}}]}`
	const keyID = "56475aa75463474c"
	envelope, err := json.Marshal(SignedCatalog{
		KeyID:     keyID,
		Payload:   base64.StdEncoding.EncodeToString([]byte(payload)),
		Signature: "BCU0hbwWiaQHALI/u7IUoSJRjH8eq4p2ExSYgRWsal7V0/wxbSX++5w85xQSfckJTT36FWAwZ+Wyl5EQ2OPWDg==",
	})
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := VerifyCatalog(envelope, map[string]string{keyID: "A6EHv/POEL4dcN0Y50vAmWfk1jCbpQ1fHdyGZBJVMbg="})
	if err != nil {
		t.Fatal(err)
	}
	if len(catalog.Probes) != 1 || catalog.Probes[0].ID != "sample-test" {
		t.Fatalf("unexpected verified catalog %+v", catalog)
	}
}
