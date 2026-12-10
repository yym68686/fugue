package model

import "testing"
import "fugue/internal/testkit"

func TestApplyAppSpecDefaultsEnablesRightSizingByDefault(t *testing.T) {
	t.Parallel()
	spec := AppSpec{}
	ApplyAppSpecDefaults(&spec)
	testkit.Requiref(t, !(spec.RightSizing == nil || spec.RightSizing.Mode != AppRightSizingModeAuto), "expected automatic right-sizing by default, got %+v", spec.RightSizing)
}

func TestApplyAppSpecDefaultsPreservesExplicitDisabledRightSizing(t *testing.T) {
	t.Parallel()
	spec := AppSpec{RightSizing: &AppRightSizingSpec{Mode: AppRightSizingModeDisabled}}
	ApplyAppSpecDefaults(&spec)
	testkit.Requiref(t, !(spec.RightSizing == nil || spec.RightSizing.Mode != AppRightSizingModeDisabled), "expected explicit disabled right-sizing to be preserved, got %+v", spec.RightSizing)
}

func TestDefaultPostgresMemoryLimitIncludesHeadroom(t *testing.T) {
	t.Parallel()
	testkit.Equal(t, DefaultPostgresMemoryLimitMebibytes(1024), 1536, "expected 1024Mi request to default to 1536Mi limit, got")
}
