package declarativerelease

import (
	"os"
	"strings"
	"testing"

	"fugue/internal/testkit"
	"gopkg.in/yaml.v3"
)

func TestAppTCPTransportIsExplicitCASConfigurationNotImageRollout(t *testing.T) {
	raw, err := os.ReadFile("../../.github/workflows/ci.yml")
	mustNoErr(t, err)
	var doc yaml.Node
	testkit.NoErr(t, yaml.Unmarshal(raw, &doc))
	job := yamlMappingValue(t, yamlMappingValue(t, doc.Content[0], "jobs"), "app_tcp_transport")
	// TestCIHasOneDeclarativeProductionEntryPoint checks the main-push-only
	// hosted selector and the dependency on its exact per-job output.
	encoded, err := yaml.Marshal(job)
	mustNoErr(t, err)
	source := string(encoded)
	for _, required := range []string{"BASE_SHA: ${{ github.event.before }}", "bash scripts/app_tcp_transport_ci.sh", "fugue-production-app-tcp-transport", "cancel-in-progress: false"} {
		testkit.Requiref(t, strings.Contains(source, required), "TCP transport lost explicit configuration fence: %s", required)
	}
	script, err := os.ReadFile("../../scripts/app_tcp_transport_ci.sh")
	mustNoErr(t, err)
	driver := string(script)
	fence := strings.Index(driver, "git diff --exit-code HEAD origin/main -- \"$config\" \"$driver\" \"$0\" .github/workflows/ci.yml")
	apply := strings.Index(driver, `python3 "$driver" "$config" --apply --evidence`)
	testkit.Require(t, !(!strings.Contains(driver, "set -euo pipefail") || !strings.Contains(driver, "git fetch origin main") ||
		!strings.Contains(driver, `git diff --quiet "$base" HEAD -- "$config" "$driver"`) ||
		!strings.Contains(driver, "scripts/reconcile_app_tcp_transport.py") || fence < 0 || apply <= fence), "TCP transport must verify the exact declaration and reconciler against main before applying")
	for _, forbidden := range []string{"docker build", "docker push", "rollout restart", "install_fugue_ha", "--force"} {
		testkit.Requiref(t, !(strings.Contains(source, forbidden) || strings.Contains(driver, forbidden)), "TCP transport cannot mutate code/workloads: %s", forbidden)
	}
}
