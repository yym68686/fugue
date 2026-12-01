//go:build !fugue_native_control

package releaseguardian

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"fugue/internal/declarativerelease"
)

// This assertion covers the legacy, topology-bound publisher only. The
// native admission and dispatch tests use separately rendered provider scopes.
func TestGuardianWriterResourcesKeepIndependentProberAndComponentScopedRBAC(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/releases/guardian/resources.json")
	if err != nil {
		t.Fatal(err)
	}
	set, err := declarativerelease.DecodeResourceSet(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if len(set.Items) != 14 {
		t.Fatalf("resource count=%d", len(set.Items))
	}
	encoded, _ := json.Marshal(set)
	source := string(encoded)
	if strings.Contains(source, `"name":"FUGUE_RELEASE_GUARDIAN_AUTHORITY_BASELINES"`) {
		t.Fatal("one-time authority baseline importer configuration is still present")
	}
	for _, required := range []string{
		`"name":"fugue-release-guardian"`, `"name":"fugue-release-canary-prober"`,
		`"value":"write"`, `"value":"guardian"`, `"value":"canary-prober"`,
		`"value":"edge-control-de,de,fugue-system,edge-control-de,fugue-fugue;edge-worker-de,de,fugue-system,edge-worker-de,edge-control-de;edge-control-us,us,fugue-system,edge-control-us,fugue-fugue;edge-worker-us,us,fugue-system,edge-worker-us,edge-control-us;api,global,fugue-system,api,fugue-fugue"`,
		`"value":"edge-control-de,de,51.38.126.103:443,fugue.pro,/healthz,ok,10;edge-worker-de,de,51.38.126.103:443,fugue.pro,/healthz,ok,10;edge-control-us,us,15.204.94.71:443,fugue.pro,/healthz,ok,10;edge-worker-us,us,15.204.94.71:443,fugue.pro,/healthz,ok,10;api,global,15.204.94.71:443,api.fugue.pro,/healthz,ok,10"`,
		`"name":"FUGUE_RELEASE_GUARDIAN_CANDIDATE_CANARY"`,
		`"value":"edge-group-country-de,51.38.126.103:18443,51.38.126.103:28443,edge-observe-canary-0731-1333.fugue.pro,/,sha256:fb47468a2cd3953c7131431991afcc6a2703f14640520102eea0a685a7e8d6de,10,candidate-canary-de-v1,/var/run/secrets/fugue-candidate-canary-de/token;edge-group-country-us,15.204.94.71:18443,15.204.94.71:28443,edge-observe-canary-0731-1333.fugue.pro,/,sha256:fb47468a2cd3953c7131431991afcc6a2703f14640520102eea0a685a7e8d6de,10,candidate-canary-us-v1,/var/run/secrets/fugue-candidate-canary-us/token"`,
		`"mountPath":"/var/run/secrets/fugue-candidate-canary-de"`,
		`"mountPath":"/var/run/secrets/fugue-candidate-canary-us"`,
		`"secretName":"fugue-edge-worker-reader-de"`,
		`"secretName":"fugue-edge-worker-reader-us"`,
		`"fieldPath":"metadata.uid"`, `"mountPath":"/tmp"`,
		`"fugue.io/edge-authority-importer":"true"`,
		`"name":"FUGUE_RELEASE_GUARDIAN_CANDIDATE_IMPORTS","value":"edge-group-country-de,http://edge-control-de.fugue-system.svc:8092/v1/edge/candidate-envelope,/var/run/secrets/fugue-candidate-import-de/token;edge-group-country-us,http://edge-control-us.fugue-system.svc:8092/v1/edge/candidate-envelope,/var/run/secrets/fugue-candidate-import-us/token"`,
		`"name":"FUGUE_RELEASE_GUARDIAN_AUTHORITY_PUBLIC_KEY_SOURCE","value":"/var/run/secrets/fugue-candidate-import-de/token,/tmp/candidate-canary-de.pub;/var/run/secrets/fugue-candidate-import-us/token,/tmp/candidate-canary-us.pub"`,
		`"name":"FUGUE_RELEASE_GUARDIAN_AUTHORITY_GROUPS","value":"edge-group-country-de,candidate-canary-de-v1,/tmp/candidate-canary-de.pub;edge-group-country-us,candidate-canary-us-v1,/tmp/candidate-canary-us.pub"`,
		`"name":"FUGUE_RELEASE_GUARDIAN_AUTHORITY_ACTIVATORS","value":"edge-group-country-de,http://edge-control-de.fugue-system.svc:8092,/var/run/secrets/fugue-authority-recovery-de/keyring.json,1,51.38.126.103:443,edge-observe-canary-0731-1333.fugue.pro,/,sha256:fb47468a2cd3953c7131431991afcc6a2703f14640520102eea0a685a7e8d6de,51.38.126.103:18443,51.38.126.103:28443;edge-group-country-us,http://edge-control-us.fugue-system.svc:8092,/var/run/secrets/fugue-authority-recovery-us/keyring.json,2,15.204.94.71:443,edge-observe-canary-0731-1333.fugue.pro,/,sha256:fb47468a2cd3953c7131431991afcc6a2703f14640520102eea0a685a7e8d6de,15.204.94.71:18443,15.204.94.71:28443"`,
		`"mountPath":"/var/run/secrets/fugue-authority-recovery-de"`,
		`"mountPath":"/var/run/secrets/fugue-authority-recovery-us"`,
		`"mountPath":"/var/run/secrets/fugue-candidate-import-us"`,
		`"secretName":"fugue-edge-control-recovery-de"`,
		`"secretName":"fugue-edge-control-recovery-us"`,
		`"name":"fugue-release-guardian-edge-control-de-import"`,
		`"name":"fugue-release-guardian-edge-control-us-import"`,
		`"app.kubernetes.io/instance":"edge-control-de"`,
		`"app.kubernetes.io/instance":"edge-control-us"`,
		`"fugue.io/edge-group-id":"edge-group-country-de"`,
		`"fugue.io/edge-group-id":"edge-group-country-us"`,
		`"port":8092,"protocol":"TCP"`,
		`"resources":["configmaps"],"verbs":["create","delete","get","list","update"]`,
		`"resources":["configmaps"],"verbs":["create","delete","get","list","update","watch"]`,
		`"resourceNames":["fugue-authority-transition-activated-edge-group-country-de","fugue-authority-transition-prepared-edge-group-country-de","fugue-authority-transition-activated-edge-group-country-us","fugue-authority-transition-prepared-edge-group-country-us"],"resources":["configmaps"],"verbs":["delete"]`,
		`"name":"FUGUE_RELEASE_GUARDIAN_ARTIFACT_MINIMUM_AGE","value":"6h"`,
		`"name":"FUGUE_RELEASE_GUARDIAN_ARTIFACT_MINIMUM_HISTORY","value":"8"`,
		`"name":"FUGUE_RELEASE_GUARDIAN_ARTIFACT_MAXIMUM_DELETES","value":"32"`,
		`"name":"FUGUE_RELEASE_GUARDIAN_ARTIFACT_PRUNE_INTERVAL","value":"5m"`,
		`"resources":["pods"],"verbs":["get","list"]`,
		`"apiGroups":["apps"],"resources":["daemonsets"],"verbs":["get"]`,
		`"apiGroups":[""],"resources":["nodes"],"verbs":["get","list"]`,
		`"name":"fugue-release-canary-placement-reader"`,
		`"resourceNames":["fugue-api-route-intent-ca-de","fugue-api-route-intent-ca-us","fugue-api-tls","fugue-app-wildcard-tls","fugue-backup-credential-envelope","fugue-edge-control-inventory-writer-de","fugue-edge-control-inventory-writer-us","fugue-edge-control-reader-de","fugue-edge-control-reader-us","fugue-edge-control-recovery-de","fugue-edge-control-recovery-us","fugue-edge-control-route-intent-identity-de","fugue-edge-control-route-intent-identity-us","fugue-edge-control-signing-de","fugue-edge-control-signing-us","fugue-edge-route-intent-identity","fugue-edge-token-vps-591f4447","fugue-edge-token-vps-84c8f0a9","fugue-edge-worker-reader-de","fugue-edge-worker-reader-us","fugue-fugue-config","fugue-fugue-edge-activation-signing-v1","fugue-fugue-platform-component-identity"],"resources":["secrets"],"verbs":["get"]`,
		`"resources":["events"],"verbs":["get","list","watch"]`,
		`"resources":["pods"],"verbs":["delete","get","list","watch"]`,
		`"resources":["pods/exec"],"verbs":["create"]`,
		`"resources":["deployments"],"verbs":["create","delete","get","list","patch","update","watch"]`,
		`"resources":["daemonsets"],"verbs":["create","delete","get","list","patch","update","watch"]`,
	} {
		if !strings.Contains(source, required) {
			t.Fatalf("Guardian resources lack %s", required)
		}
	}
	if strings.Count(source, `"resources":["secrets"]`) != 1 {
		t.Fatal("Guardian Secret metadata access is not one exact resourceNames-scoped rule")
	}
	guardianConfigMapRules := 0
	memberReader := false
	placementReader := false
	guardianGeneralDelete := false
	guardianTransitionDelete := false
	for _, item := range set.Items {
		metadata, _ := item["metadata"].(map[string]any)
		name, _ := metadata["name"].(string)
		if item["kind"] == "ClusterRole" && name == "fugue-release-guardian-edge-membership" {
			rawRules, _ := json.Marshal(item["rules"])
			if name != "fugue-release-guardian-edge-membership" || string(rawRules) != `[{"apiGroups":[""],"resources":["nodes"],"verbs":["get","list"]}]` {
				t.Fatal("managed membership must only add read-only Node access")
			}
			memberReader = true
		}
		if item["kind"] == "ClusterRole" && name != "fugue-release-guardian-edge-membership" {
			rawRules, _ := json.Marshal(item["rules"])
			if name != "fugue-release-canary-placement-reader" || string(rawRules) != `[{"apiGroups":[""],"resources":["nodes"],"verbs":["get","list"]}]` {
				t.Fatal("placement inspection must only grant exact Node reads")
			}
			placementReader = true
		}
		if item["kind"] != "Role" || name != "fugue-release-guardian" {
			continue
		}
		var role struct {
			Rules []struct {
				Resources     []string `json:"resources"`
				ResourceNames []string `json:"resourceNames"`
				Verbs         []string `json:"verbs"`
			} `json:"rules"`
		}
		itemRaw, _ := json.Marshal(item)
		_ = json.Unmarshal(itemRaw, &role)
		for _, rule := range role.Rules {
			if len(rule.Resources) == 1 && rule.Resources[0] == "configmaps" {
				guardianConfigMapRules++
				switch {
				case len(rule.ResourceNames) == 0 && strings.Join(rule.Verbs, ",") == "create,delete,get,list,update,watch":
					guardianGeneralDelete = true
				case strings.Join(rule.ResourceNames, ",") == "fugue-authority-transition-activated-edge-group-country-de,fugue-authority-transition-prepared-edge-group-country-de,fugue-authority-transition-activated-edge-group-country-us,fugue-authority-transition-prepared-edge-group-country-us" && strings.Join(rule.Verbs, ",") == "delete":
					guardianTransitionDelete = true
				default:
					t.Fatal("Guardian ConfigMap retention permission is not the exact bounded writer rule")
				}
			}
		}
	}
	if guardianConfigMapRules != 2 || !guardianGeneralDelete || !guardianTransitionDelete || !memberReader || !placementReader {
		t.Fatal("Guardian ConfigMap permissions do not preserve the transition bridge and retention writer")
	}
	for _, forbidden := range []string{`"resources":["events","pods"]`, `"resources":["pods"],"verbs":["*"]`, `"resources":["pods/exec"],"verbs":["*"]`, `"daemonsets/status"`, `"deployments/status"`, `"clusterroles"`, `"clusterrolebindings"`} {
		if strings.Contains(source, forbidden) {
			t.Fatalf("shadow Guardian resources grant forbidden capability %s", forbidden)
		}
	}
}
