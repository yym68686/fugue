package platformproducer

import (
	"fmt"
	"maps"

	"fugue/internal/platformconfig"
)

// CompilationFingerprint identifies a source under a specific compiler
// contract. DNS input is hashed in its entirety, including retained traffic
// evidence; ordinary inputs use the existing behavior-based fingerprint.
// The fingerprint is not a publication authorization.
func CompilationFingerprint(policy Policy, authority string, captured, dnsInput platformconfig.CompileRequest) (version, digest string, err error) {
	var source string
	if policy.InputSource == DNSProducerInputSource {
		source, err = platformconfig.Digest(struct {
			Authority string
			Request   platformconfig.CompileRequest
		}{authority, dnsInput})
	} else {
		source, err = SourceDigest(captured.Intent, captured.Policy, captured.RuntimeSnapshot, authority)
	}
	if err != nil {
		return "", "", err
	}
	version = platformconfig.CompilerVersion
	if captured.Policy.RuntimeInputMode == platformconfig.RuntimeInputConfigurationV1 {
		version = platformconfig.ConfigurationInputCompilerVersion
	}
	if captured.OmitOriginalInput {
		version = platformconfig.CompactOnlyInputCompilerVersion
	}
	digest, err = platformconfig.Digest(struct{ Compiler, Source string }{version, source})
	return version, digest, err
}

// BindCompilationInput attaches producer provenance after the caller has
// selected the exact source. It never mutates the shared capture or publishes
// the resulting compilation.
func BindCompilationInput(policy Policy, authority, sourceDigest string, captured platformconfig.CompileRequest) (platformconfig.CompileRequest, error) {
	if captured.Intent.Scope != policy.TargetScope || captured.Policy.Scope != policy.TargetScope {
		return platformconfig.CompileRequest{}, fmt.Errorf("producer capture scope differs")
	}
	facts := maps.Clone(captured.RuntimeSnapshot.Facts)
	if facts == nil {
		facts = make(map[string]any, 1)
	}
	binding := map[string]any{"policy_release_id": authority, "source_digest": sourceDigest}
	if policy.InputSource == "business-static-intent" {
		binding["static_intent_artifact_id"], binding["static_intent_digest"] = policy.StaticIntentArtifactID, policy.StaticIntentDigest
		if policy.DNSPolicyArtifactID != "" {
			binding["dns_policy_artifact_id"], binding["dns_policy_digest"] = policy.DNSPolicyArtifactID, policy.DNSPolicyDigest
		}
	}
	facts["configuration_producer"] = binding
	captured.RuntimeSnapshot.Facts = facts
	return captured, nil
}
