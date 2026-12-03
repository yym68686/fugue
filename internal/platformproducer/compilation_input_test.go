package platformproducer

import (
	"reflect"
	"testing"

	"fugue/internal/platformconfig"
)

func TestCompilationFingerprintPreservesProducerEncoding(t *testing.T) {
	const authority = "policy-release"
	input := platformconfig.CompileRequest{
		Intent: platformconfig.PlatformIntent{Scope: "global"},
		Policy: platformconfig.PolicySnapshot{Scope: "global"},
	}
	dnsInput := input
	dnsInput.PreviousTrafficPublication = &platformconfig.PreviousTrafficPublicationInput{
		Reference: platformconfig.PreviousTrafficPublicationReference{ReleaseID: "previous-release", FencingToken: 7},
	}
	for _, tc := range []struct {
		name, source, mode, version string
		compact                     bool
	}{
		{"ordinary", "business-static-intent", "", platformconfig.CompilerVersion, false},
		{"configuration", "business-static-intent", platformconfig.RuntimeInputConfigurationV1, platformconfig.ConfigurationInputCompilerVersion, false},
		{"compact", "business-static-intent", platformconfig.RuntimeInputConfigurationV1, platformconfig.CompactOnlyInputCompilerVersion, true},
		{"dns", DNSProducerInputSource, "", platformconfig.CompilerVersion, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			captured := input
			captured.Policy.RuntimeInputMode = tc.mode
			captured.OmitOriginalInput = tc.compact
			var source string
			var err error
			if tc.source == DNSProducerInputSource {
				source, err = platformconfig.Digest(struct {
					Authority string
					Request   platformconfig.CompileRequest
				}{authority, dnsInput})
			} else {
				source, err = SourceDigest(captured.Intent, captured.Policy, captured.RuntimeSnapshot, authority)
			}
			if err != nil {
				t.Fatal(err)
			}
			want, err := platformconfig.Digest(struct{ Compiler, Source string }{tc.version, source})
			if err != nil {
				t.Fatal(err)
			}
			version, got, err := CompilationFingerprint(Policy{InputSource: tc.source}, authority, captured, dnsInput)
			if err != nil || version != tc.version || got != want {
				t.Fatalf("fingerprint = %s %s (%v), want %s %s", version, got, err, tc.version, want)
			}
		})
	}
}

func TestBindCompilationInputDoesNotMutateSharedCapture(t *testing.T) {
	const authority, source = "policy-release", "source-digest"
	policy := Policy{InputSource: "business-static-intent", TargetScope: "global",
		StaticIntentArtifactID: "static-id", StaticIntentDigest: "static-digest",
		DNSPolicyArtifactID: "dns-id", DNSPolicyDigest: "dns-digest"}
	captured := platformconfig.CompileRequest{
		Intent:          platformconfig.PlatformIntent{Scope: "global"},
		Policy:          platformconfig.PolicySnapshot{Scope: "global"},
		RuntimeSnapshot: platformconfig.RuntimeSnapshot{Facts: map[string]any{"other": "preserved"}},
	}
	got, err := BindCompilationInput(policy, authority, source, captured)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"other": "preserved", "configuration_producer": map[string]any{
		"policy_release_id": authority, "source_digest": source,
		"static_intent_artifact_id": "static-id", "static_intent_digest": "static-digest",
		"dns_policy_artifact_id": "dns-id", "dns_policy_digest": "dns-digest",
	}}
	if !reflect.DeepEqual(want, got.RuntimeSnapshot.Facts) || len(captured.RuntimeSnapshot.Facts) != 1 {
		t.Fatalf("bound facts = %v, original facts = %v", got.RuntimeSnapshot.Facts, captured.RuntimeSnapshot.Facts)
	}
	captured.Intent.Scope = "other"
	if _, err := BindCompilationInput(policy, authority, source, captured); err == nil {
		t.Fatal("accepted a capture for a different target")
	}
}
