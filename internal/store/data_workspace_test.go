package store

import (
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestDefaultDataBackendWithoutEnvUsesManagedBlobAPI(t *testing.T) {
	clearDefaultDataBackendEnv(t)

	stateStore := newStoreTestDatabase(t, "")
	backend, err := stateStore.GetDataBackend(stateStore.DefaultDataBackendID(), "", true)
	mustNoErr(t, err)
	testkit.Requiref(t, backend.Provider == model.DataBackendProviderFugueManaged, "expected unmanaged local default to be fugue-managed, got %+v", backend)
	testkit.Requiref(t, !(!backend.Capabilities.FugueManagedBlobAPI || backend.Capabilities.S3Compatible), "expected managed blob API capabilities, got %+v", backend.Capabilities)
}

func TestSeedDefaultDataBackendFromEnvStoresEncryptedCredentials(t *testing.T) {
	t.Setenv("FUGUE_DATA_BACKEND_PROVIDER", model.DataBackendProviderCloudflareR2)
	t.Setenv("FUGUE_DATA_R2_ACCOUNT_ID", "acct123")
	t.Setenv("FUGUE_DATA_BACKEND_BUCKET", "fugue-data")
	t.Setenv("FUGUE_DATA_BACKEND_PREFIX", "prod")
	t.Setenv("FUGUE_DATA_BACKEND_ACCESS_KEY_ID", "access-key")
	t.Setenv("FUGUE_DATA_BACKEND_SECRET_ACCESS_KEY", "secret-key")
	t.Setenv("FUGUE_DATA_CREDENTIAL_ENCRYPTION_KEY", "test-encryption-key")

	stateStore := newStoreTestDatabase(t, "")
	backend, err := stateStore.GetDataBackend(stateStore.DefaultDataBackendID(), "", true)
	mustNoErr(t, err)
	testkit.Requiref(t, !(backend.Provider != model.DataBackendProviderCloudflareR2 || backend.Bucket != "fugue-data" || backend.Prefix != "prod"), "unexpected seeded backend: %+v", backend)
	testkit.Requiref(t, backend.Endpoint == "https://acct123.r2.cloudflarestorage.com", "unexpected R2 endpoint %q", backend.Endpoint)
	testkit.Requiref(t, backend.Credentials.AccessKeyID == "access-key", "expected redacted backend to keep access key id, got %+v", backend.Credentials)
	testkit.Requiref(t, backend.Credentials.SecretAccessKey == "", "expected secret access key to be redacted from metadata, got %+v", backend.Credentials)
	forUse, err := stateStore.GetDataBackendForUse(stateStore.DefaultDataBackendID(), "", true)
	mustNoErr(t, err)
	testkit.Requiref(t, !(forUse.Credentials.AccessKeyID != "access-key" || forUse.Credentials.SecretAccessKey != "secret-key"), "expected unredacted credentials for backend use, got %+v", forUse.Credentials)
	testkit.Require(t, forUse.CredentialSecretID != "", "expected encrypted credential secret id")
	rotated, err := stateStore.RotateDataBackendCredentials(stateStore.DefaultDataBackendID(), "", true, model.DataBackendCredentials{AccessKeyID: "rotated-access", SecretAccessKey: "rotated-secret"})
	mustNoErr(t, err)
	testkit.Requiref(t, !(rotated.Credentials.AccessKeyID != "rotated-access" || rotated.Credentials.SecretAccessKey != ""), "expected rotated backend credentials to be redacted, got %+v", rotated.Credentials)
	rotatedForUse, err := stateStore.GetDataBackendForUse(stateStore.DefaultDataBackendID(), "", true)
	mustNoErr(t, err)
	testkit.Requiref(t, !(rotatedForUse.Credentials.AccessKeyID != "rotated-access" || rotatedForUse.Credentials.SecretAccessKey != "rotated-secret"), "expected rotated unredacted credentials for backend use, got %+v", rotatedForUse.Credentials)
}

func clearDefaultDataBackendEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"FUGUE_DATA_BACKEND_PROVIDER",
		"FUGUE_DATA_BACKEND_BUCKET",
		"FUGUE_DATA_BACKEND_ACCESS_KEY_ID",
		"FUGUE_DATA_BACKEND_SECRET_ACCESS_KEY",
		"FUGUE_DATA_BACKEND_SESSION_TOKEN",
		"FUGUE_DATA_BACKEND_ENDPOINT",
		"FUGUE_DATA_R2_ACCOUNT_ID",
		"FUGUE_DATA_BACKEND_REGION",
		"FUGUE_DATA_BACKEND_PREFIX",
		"FUGUE_DATA_CREDENTIAL_ENCRYPTION_KEY",
	} {
		t.Setenv(key, "")
	}
}
