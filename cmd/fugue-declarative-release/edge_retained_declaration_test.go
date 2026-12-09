package main

import (
	"testing"

	"fugue/internal/declarativerelease"
	"fugue/internal/testkit"
)

func TestRetainedWorkerDeclarationRequiresExactPublishedRuntime(t *testing.T) {
	release, old, next, _ := retirementFixture(t)
	live := retirementLive(t, release, next)
	target := declarativerelease.TargetIdentity{Present: true, ConfigSHA: "source", ManifestSHA: "manifest", OCIRevision: "revision", ImageRef: "image"}
	testkit.Require(t, retainedWorkerDeclarationMatches(target, target, next, live), "exact immutable retained declaration rejected")
	testkit.Require(t, !retainedWorkerDeclarationMatches(target, target, old, live), "obsolete LKG environment was substituted for the committed Worker")
	for _, mutate := range []func(*declarativerelease.TargetIdentity){
		func(value *declarativerelease.TargetIdentity) { value.ConfigSHA = "other" },
		func(value *declarativerelease.TargetIdentity) { value.ManifestSHA = "other" },
		func(value *declarativerelease.TargetIdentity) { value.OCIRevision = "other" },
		func(value *declarativerelease.TargetIdentity) { value.ImageRef = "other" },
		func(value *declarativerelease.TargetIdentity) { value.Present = false },
	} {
		changed := target
		mutate(&changed)
		testkit.Require(t, !retainedWorkerDeclarationMatches(changed, target, next, live), "unbound retained identity accepted")
	}
	container, _, _ := retirementContainer(live, "containers", "dns")
	container["image"] = "foreign"
	testkit.Require(t, !retainedWorkerDeclarationMatches(target, target, next, live), "unreviewed runtime drift accepted")
}
