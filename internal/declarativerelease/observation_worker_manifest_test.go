package declarativerelease

import (
	"bytes"
	"encoding/json"
	"os"
	"reflect"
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
		t.Fatal("the release may manage only its Deployment and its dedicated, unprivileged ServiceAccount")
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
	containers := apiTLSArray(t, pod, "containers")
	if len(containers) != 2 {
		t.Fatal("worker must have only its main container and scoped renewer")
	}
	container := apiTLSNamedObject(t, containers, "name", "observation-worker")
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
	mode := stringField(apiTLSNamedObject(t, env, "name", "FUGUE_OBSERVATION_PASSIVE_ASN_SHADOW_MODE"), "value")
	if mode != "enrollment-only" && mode != "compare" {
		t.Fatalf("unexpected shadow mode: %q", mode)
	}
	comparison := mode == "compare"
	envCount, volumeCount, mountCount := 9, 5, 4
	if comparison {
		envCount++
		volumeCount++
		mountCount++
		// The comparison release must be declared explicitly. The separate
		// stage preflight verifies that no inventory or database grants exist.
		stageRaw, err := os.ReadFile("../../deploy/releases/observation-worker/comparison-stage.json")
		if err != nil {
			t.Fatal(err)
		}
		var stage struct {
			Schema   string   `json:"schema"`
			DNSNodes []string `json:"dnsNodes"`
		}
		if err := json.Unmarshal(stageRaw, &stage); err != nil || stage.Schema != "fugue.passive-asn-comparison-stage/v1" || len(stage.DNSNodes) == 0 {
			t.Fatal("comparison requires an explicit staging declaration")
		}
		assertObservationProjection(t, apiTLSNamedObject(t, env, "name", "FUGUE_OBSERVATION_PASSIVE_ASN_SHADOW_NAMESPACE"),
			`{"name":"FUGUE_OBSERVATION_PASSIVE_ASN_SHADOW_NAMESPACE","valueFrom":{"fieldRef":{"apiVersion":"v1","fieldPath":"metadata.namespace"}}}`)
	}
	if len(env) != envCount || container["envFrom"] != nil {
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
	if len(volumes) != volumeCount || len(mounts) != mountCount {
		t.Fatal("the main worker may mount retention inputs, public roots and its read-only leaf bundle")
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
	for name, value := range map[string]string{
		"FUGUE_OBSERVATION_PASSIVE_ASN_SHADOW_MODE":           mode,
		"FUGUE_OBSERVATION_PASSIVE_ASN_SHADOW_CREDENTIAL_DIR": "/var/run/fugue-passive-asn/bundle",
		"FUGUE_OBSERVATION_PASSIVE_ASN_SHADOW_CA_FILE":        "/var/run/fugue-passive-asn/trust/diagnostic-ca.crt",
	} {
		entry := apiTLSNamedObject(t, env, "name", name)
		if len(entry) != 2 || stringField(entry, "value") != value {
			t.Fatal("the worker must use only its declared shadow mode and diagnostic paths")
		}
	}
	for _, name := range []string{"passive-asn-bundle", "passive-asn-trust"} {
		mount := apiTLSNamedObject(t, mounts, "name", name)
		if mount["readOnly"] != true || mount["subPath"] != nil {
			t.Fatalf("main worker mount %q is not an independent read-only volume", name)
		}
	}
	if comparison {
		assertObservationProjection(t, apiTLSNamedObject(t, volumes, "name", "passive-asn-inventory"),
			`{"name":"passive-asn-inventory","projected":{"defaultMode":288,"sources":[{"serviceAccountToken":{"expirationSeconds":600,"path":"token"}},{"configMap":{"name":"kube-root-ca.crt","items":[{"key":"ca.crt","path":"ca.crt"}]}}]}}`)
		assertObservationProjection(t, apiTLSNamedObject(t, mounts, "name", "passive-asn-inventory"),
			`{"name":"passive-asn-inventory","mountPath":"/var/run/secrets/kubernetes.io/serviceaccount","readOnly":true}`)
	}
	renewer := apiTLSNamedObject(t, containers, "name", "diagnostic-renewer")
	if renewer["env"] != nil || renewer["envFrom"] != nil {
		t.Fatal("renewer must not inherit database or platform environment credentials")
	}
	renewerMounts := apiTLSArray(t, renewer, "volumeMounts")
	if len(renewerMounts) != 3 {
		t.Fatal("renewer must receive only its public roots, bundle and enrollment token")
	}
	for name, readOnly := range map[string]bool{"passive-asn-bundle": false, "passive-asn-trust": true, "passive-asn-enrollment": true} {
		mount := apiTLSNamedObject(t, renewerMounts, "name", name)
		if mount["readOnly"] != readOnly || mount["subPath"] != nil {
			t.Fatalf("unexpected permissions on renewer mount %q", name)
		}
	}
	token := apiTLSNamedObject(t, volumes, "name", "passive-asn-enrollment")
	sources := apiTLSArray(t, apiTLSObject(t, token, "projected"), "sources")
	if len(sources) != 1 {
		t.Fatal("renewal volume may project only its audience-specific token")
	}
	accountToken := apiTLSObject(t, sources[0].(map[string]any), "serviceAccountToken")
	if len(accountToken) != 3 || stringField(accountToken, "audience") != "passive-asn-diagnostic-issuer.fugue.internal" ||
		stringField(accountToken, "path") != "token" {
		t.Fatal("renewer received an unexpected token")
	}
}

func assertObservationProjection(t *testing.T, actual map[string]any, expected string) {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewBufferString(expected))
	decoder.UseNumber()
	var want map[string]any
	if err := decoder.Decode(&want); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(actual, want) {
		t.Fatalf("unexpected observation projection: %s", actual["name"])
	}
}
