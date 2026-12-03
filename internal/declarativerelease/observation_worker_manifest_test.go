package declarativerelease

import (
	"bytes"
	"os"
	"testing"
)

func TestObservationWorkerManifestUsesOnlyItsOwnCredentials(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/releases/observation-worker/resources.json")
	if err != nil {
		t.Fatal(err)
	}
	set, err := DecodeResourceSet(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if len(set.Items) != 2 {
		t.Fatal("the standby release may add only its dedicated, unprivileged ServiceAccount")
	}
	deployment, account := set.Items[0], set.Items[1]
	meta := apiTLSObject(t, account, "metadata")
	const accountName = "fugue-observation-worker"
	if len(account) != 4 || len(meta) != 2 || account["apiVersion"] != "v1" || account["kind"] != "ServiceAccount" ||
		account["automountServiceAccountToken"] != false || meta["name"] != accountName || meta["namespace"] != "fugue-system" {
		t.Fatal("the worker account must not have token automount, bindings, or Secret references")
	}
	if deployment["kind"] != "Deployment" {
		t.Fatal("the resource set must contain the active worker Deployment")
	}
	pod := apiTLSObject(t, apiTLSObject(t, apiTLSObject(t, deployment, "spec"), "template"), "spec")
	if pod["automountServiceAccountToken"] != false || pod["serviceAccountName"] != accountName {
		t.Fatal("worker needs a dedicated identity without Kubernetes tokens or API credential mounts")
	}
	container := apiTLSNamedObject(t, apiTLSArray(t, pod, "containers"), "name", "observation-worker")
	startup := apiTLSObject(t, apiTLSObject(t, container, "startupProbe"), "httpGet")
	if stringField(startup, "path") != "/sample-retention/readyz" || stringField(startup, "port") != "metrics" {
		t.Fatal("the new worker must prove sample retention is ready before rolling out")
	}
	registry, err := os.ReadFile("../../deploy/releases/components.json")
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(registry, []byte("/sample-retention/readyz")) {
		t.Fatal("release health checks must be supported by the previous worker")
	}
	env := apiTLSArray(t, container, "env")
	if len(env) != 6 || container["envFrom"] != nil {
		t.Fatalf("unexpected extra worker environment: %#v", env)
	}
	memory := apiTLSNamedObject(t, env, "name", "GOMEMLIMIT")
	if len(memory) != 2 || stringField(memory, "value") != "384MiB" {
		t.Fatalf("unexpected worker memory setting: %#v", memory)
	}
	retention := apiTLSNamedObject(t, env, "name", "FUGUE_OBSERVATION_QUALITY_EVIDENCE_RETENTION")
	if len(retention) != 2 || stringField(retention, "value") != "enabled" {
		t.Fatalf("worker retention setting must be a literal, not a secret reference: %#v", retention)
	}
	dsn := apiTLSNamedObject(t, env, "name", "FUGUE_OBSERVATION_DATABASE_URL")
	key := apiTLSObject(t, apiTLSObject(t, dsn, "valueFrom"), "secretKeyRef")
	if stringField(key, "name") != "fugue-observation-worker-database" || stringField(key, "key") != "database-url" {
		t.Fatalf("worker must not reuse the API database credential: %#v", key)
	}
	samplePolicy := apiTLSNamedObject(t, env, "name", "FUGUE_OBSERVATION_SAMPLE_RETENTION_POLICY_FILE")
	if len(samplePolicy) != 2 || stringField(samplePolicy, "value") != "/etc/fugue-observation/observation-retention.json" {
		t.Fatalf("sample retention must use only the projected policy file: %#v", samplePolicy)
	}
	heartbeatPolicy := apiTLSNamedObject(t, env, "name", "FUGUE_OBSERVATION_HEARTBEAT_RETENTION_POLICY_FILE")
	heartbeatKeys := apiTLSNamedObject(t, env, "name", "FUGUE_OBSERVATION_HEARTBEAT_AUDIT_KEYS_FILE")
	if len(heartbeatPolicy) != 2 || heartbeatPolicy["value"] != samplePolicy["value"] || len(heartbeatKeys) != 2 ||
		stringField(heartbeatKeys, "value") != "/etc/fugue-heartbeat/keys.json" {
		t.Fatal("heartbeat retention requires its policy and derived audit key file")
	}
	volumes := apiTLSArray(t, pod, "volumes")
	mounts := apiTLSArray(t, container, "volumeMounts")
	if len(volumes) != 2 || len(mounts) != 2 {
		t.Fatal("only the retention policy and derived heartbeat audit key projections may be mounted")
	}
	volume := apiTLSNamedObject(t, volumes, "name", "sample-retention-policy")
	mount := apiTLSNamedObject(t, mounts, "name", "sample-retention-policy")
	config := apiTLSObject(t, volume, "configMap")
	items := apiTLSArray(t, config, "items")
	if len(volume) != 2 || stringField(config, "name") != "fugue-storage-policy" || len(items) != 1 ||
		stringField(mount, "mountPath") != "/etc/fugue-observation" || mount["readOnly"] != true || mount["subPath"] != nil {
		t.Fatal("sample retention must receive only its hot-reloadable read-only ConfigMap")
	}
	item := apiTLSNamedObject(t, items, "key", "observation-retention.json")
	if stringField(item, "path") != "observation-retention.json" {
		t.Fatal("sample retention policy projection has the wrong path")
	}
	auditVolume := apiTLSNamedObject(t, volumes, "name", "heartbeat-audit")
	auditMount := apiTLSNamedObject(t, mounts, "name", "heartbeat-audit")
	auditSecret := apiTLSObject(t, auditVolume, "secret")
	auditItems := apiTLSArray(t, auditSecret, "items")
	if len(auditVolume) != 2 || stringField(auditSecret, "secretName") != "fugue-observation-heartbeat-audit" || len(auditItems) != 1 ||
		stringField(auditMount, "mountPath") != "/etc/fugue-heartbeat" || auditMount["readOnly"] != true || auditMount["subPath"] != nil ||
		stringField(apiTLSNamedObject(t, auditItems, "key", "keys.json"), "path") != "keys.json" {
		t.Fatal("heartbeat retention may only read its hot-reloadable derived key projection")
	}
}
