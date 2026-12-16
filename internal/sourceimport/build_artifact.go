package sourceimport

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
)

type artifactReuseKey struct{}
type artifactReuse func(ctx context.Context, configuration, ref string, build func() error) error

// WithBuildArtifactReuse lets the owner coordinate equivalent outputs at the
// last point before registration. Every import still resolves and authorizes
// its own checkout and computes its own deployment metadata.
func WithBuildArtifactReuse(ctx context.Context, reuse func(context.Context, string, string, func() error) error) context.Context {
	return context.WithValue(ctx, artifactReuseKey{}, artifactReuse(reuse))
}

func builderArtifactConfiguration(ctx context.Context, kind string) string {
	effective, ok := ctx.Value(builderEffectivePolicyKey{}).(builderEffectivePolicy)
	if !ok || effective.policy.memoryHistoryKey == "" {
		return ""
	}
	// The recipe hash binds the resolved toolchain, paths, overlays and generated
	// configuration. Include effective registry settings and build arguments,
	// excluding the per-operation output tag. Raw values never leave the builder.
	data, err := json.Marshal([]any{kind, effective.policy.memoryHistoryKey, kanikoDestinationArgs("output")})
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%x", sha256.Sum256(data))
}

type artifactRecorderKey struct{}
type artifactRecorder func(context.Context, string, string, bool) error

// Unlike diagnostic evidence, these checkpoints are required for durable
// ownership. Registration failure prevents execution; commit failure leaves the
// registered intent available for an independent reconciliation attempt.
func WithBuildArtifactRecorder(ctx context.Context, record func(context.Context, string, string, bool) error) context.Context {
	return context.WithValue(ctx, artifactRecorderKey{}, artifactRecorder(record))
}
func recordBuildArtifact(ctx context.Context, job, ref string, completed bool) error {
	record, _ := ctx.Value(artifactRecorderKey{}).(artifactRecorder)
	if record == nil {
		return nil
	}
	return record(ctx, job, ref, completed)
}
