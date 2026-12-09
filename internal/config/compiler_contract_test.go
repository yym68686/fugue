package config

import "testing"
import "fugue/internal/testkit"

func TestProductionCompilerCannotResurrectOriginalInputWriter(t *testing.T) {
	for _, value := range []string{"", "false", "0", "true"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv("FUGUE_COMPILER_INPUT_OMIT_ORIGINAL", value)
			testkit.Require(t, APIFromEnv().CompilerInputOmitOriginal, "old writer re-enabled by deployment environment")
		})
	}
}
