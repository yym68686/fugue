package passivebackend

import (
	"net/http"
	"path/filepath"
	"testing"

	"fugue/internal/observationdiagnostics"
	"fugue/internal/testkit"
)

func TestDiagnosticBackendIsOptIn(t *testing.T) {
	stop, err := startBackend(func(string) string { return "" }, observationdiagnostics.DNS, nil, nil)
	testkit.Requiref(t, !(err != nil || stop == nil), "disabled diagnostics should not require a handler or credentials: %v", err)
	stop()
}

func TestDiagnosticBackendRequiresCompleteScopedConfiguration(t *testing.T) {
	ip, port, dir := "FUGUE_PASSIVE_ASN_DIAGNOSTIC_POD_IP", "FUGUE_PASSIVE_ASN_DIAGNOSTIC_PORT", "FUGUE_PASSIVE_ASN_DIAGNOSTIC_CREDENTIAL_DIR"
	namespace, uid := "FUGUE_PASSIVE_ASN_DIAGNOSTIC_POD_NAMESPACE", "FUGUE_PASSIVE_ASN_DIAGNOSTIC_POD_UID"
	trust := "FUGUE_PASSIVE_ASN_DIAGNOSTIC_CA_FILE"
	valid := map[string]string{ip: "127.0.0.1", port: "8443", dir: t.TempDir(), namespace: "example", uid: "example-uid",
		trust: filepath.Join(t.TempDir(), "diagnostic-ca.crt")}
	for _, test := range []struct{ field, value string }{
		{ip, ""}, {ip, "0.0.0.0"}, {ip, "::"}, {ip, "localhost"}, {ip, "127.0.0.1:8443"},
		{ip, "::ffff:127.0.0.1"}, {ip, "fe80::33%en0"}, {ip, "224.0.0.1"},
		{port, ""}, {port, "0"}, {port, "65536"}, {port, "+8443"}, {port, "08443"},
		{dir, ""}, {dir, "relative"}, {dir, string(filepath.Separator)}, {namespace, ""}, {uid, ""},
		{trust, ""}, {trust, "relative"}, {trust, string(filepath.Separator)},
	} {
		t.Run(test.field+"="+test.value, func(t *testing.T) {
			stop, err := startBackend(func(key string) string {
				if key == test.field {
					return test.value
				}
				return valid[key]
			}, observationdiagnostics.Front, http.NotFoundHandler(), nil)
			if err == nil {
				stop()
				t.Fatal("incomplete or broader diagnostic configuration enabled the listener")
			}
		})
	}
}
