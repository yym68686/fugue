package api

import (
	"strings"
	"testing"

	"fugue/internal/nodehostpolicy"
	"fugue/internal/testkit"
)

func TestNodeHostPolicyInstallScriptWiring(t *testing.T) {
	server := &Server{}
	const base = "https://control.example.test"
	updater, join := server.nodeUpdaterInstallScript(base), server.joinClusterInstallScript(base)
	for name, script := range map[string]string{"updater": updater, "join": join} {
		testkit.Requiref(t, !(!strings.Contains(script, nodehostpolicy.MemorySafetyShell()) ||
			strings.Contains(script, "__FUGUE_HOST_MEMORY_SAFETY_LIBRARY__")), "%s installer did not embed the exact memory safety policy", name)
	}
	testkit.Require(t, !(!strings.Contains(updater, nodehostpolicy.JournaldShell()) ||
		strings.Contains(updater, "__FUGUE_HOST_JOURNALD_POLICY_LIBRARY__")), "node updater did not embed the exact journald policy")
}
