package api

import (
	"os/exec"
	"strings"
	"testing"

	"fugue/internal/api/internal/nodeinstaller"
	localpvhost "fugue/internal/localpvsafety/host"
	"fugue/internal/noderesourcepolicy"
	"fugue/internal/testkit"
)

func TestNodeUpdaterIncludesLocalPVUnitConvergenceAndFreshEvidence(t *testing.T) {
	testkit.Requiref(t, nodeinstaller.Version == noderesourcepolicy.UpdaterVersion, "API script generation %s differs from node diagnostics rollout target %s", nodeinstaller.Version, noderesourcepolicy.UpdaterVersion)
	script := (&Server{}).nodeUpdaterInstallScript("https://control.example.test")
	for _, want := range []string{
		localpvhost.BootUnitShellLibrary(),
		"  reconcile_localpv_boot_unit\n",
		`FUGUE_HEARTBEAT_LOCALPV_BOOT_UNIT="$(localpv_boot_unit_observation observe)"`,
		`"localpv_boot_unit", "storage", status`,
	} {
		testkit.Requiref(t, strings.Contains(script, want), "updater omits LocalPV convergence or observation %q", want)
	}
	testkit.Require(t, !strings.Contains(script, "__FUGUE_LOCALPV_UNIT_LIBRARY__"), "LocalPV library was not embedded")
	cmd := exec.Command("bash", "-n")
	cmd.Stdin = strings.NewReader(script)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("updater script is invalid: %v\n%s", err, output)
	}
}
