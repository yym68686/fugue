package model

import "testing"
import "fugue/internal/testkit"

func TestKernelBreakGlassScopeMustBeExplicit(t *testing.T) {
	platformAdmin := Principal{
		ActorType: ActorTypeAPIKey,
		Scopes:    map[string]struct{}{"platform.admin": {}},
	}
	testkit.Require(t, platformAdmin.HasScope("artifact.kernel_break_glass"), "platform.admin should retain ordinary inherited administration scopes")
	testkit.Require(t, !platformAdmin.HasExplicitScope("artifact.kernel_break_glass"), "platform.admin must not inherit kernel break-glass authority")

	explicit := platformAdmin
	explicit.Scopes = map[string]struct{}{
		"platform.admin":              {},
		"artifact.kernel_break_glass": {},
	}
	testkit.Require(t, explicit.HasExplicitScope("artifact.kernel_break_glass"), "explicit kernel break-glass scope was not recognized")

	bootstrap := Principal{ActorType: ActorTypeBootstrap}
	testkit.Require(t, bootstrap.HasExplicitScope("artifact.kernel_break_glass"), "bootstrap recovery identity must retain explicit emergency authority")
}
