package declarativerelease

import (
	"os"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestAppTCPTransportIsExplicitCASConfigurationNotImageRollout(t *testing.T) {
	raw, err := os.ReadFile("../../.github/workflows/ci.yml")
	if err != nil {
		t.Fatal(err)
	}
	var doc yaml.Node
	if err = yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	job := yamlMappingValue(t, yamlMappingValue(t, doc.Content[0], "jobs"), "app_tcp_transport")
	// TestCIHasOneDeclarativeProductionEntryPoint checks the main-push-only
	// hosted selector and the dependency on its exact per-job output.
	encoded, err := yaml.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	source := string(encoded)
	for _, required := range []string{"BASE_SHA: ${{ github.event.before }}", "bash scripts/app_tcp_transport_ci.sh", "fugue-production-app-tcp-transport", "cancel-in-progress: false"} {
		if !strings.Contains(source, required) {
			t.Fatalf("TCP transport lost explicit configuration fence: %s", required)
		}
	}
	script, err := os.ReadFile("../../scripts/app_tcp_transport_ci.sh")
	if err != nil {
		t.Fatal(err)
	}
	driver := string(script)
	fence := strings.Index(driver, "git diff --exit-code HEAD origin/main -- \"$config\" \"$driver\" \"$0\" .github/workflows/ci.yml")
	apply := strings.Index(driver, `python3 "$driver" "$config" --apply --evidence`)
	if !strings.Contains(driver, "set -euo pipefail") || !strings.Contains(driver, "git fetch origin main") ||
		!strings.Contains(driver, `git diff --quiet "$base" HEAD -- "$config" "$driver"`) ||
		!strings.Contains(driver, "scripts/reconcile_app_tcp_transport.py") || fence < 0 || apply <= fence {
		t.Fatal("TCP transport must verify the exact declaration and reconciler against main before applying")
	}
	for _, forbidden := range []string{"docker build", "docker push", "rollout restart", "install_fugue_ha", "--force"} {
		if strings.Contains(source, forbidden) || strings.Contains(driver, forbidden) {
			t.Fatalf("TCP transport cannot mutate code/workloads: %s", forbidden)
		}
	}
}
