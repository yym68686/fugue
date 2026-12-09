package sourceimport

import (
	"context"
	"errors"
	"fugue/internal/testkit"
	"testing"
)

func TestBuildArtifactRegistrationPrecedesExecutionAndCommitIsRequired(t *testing.T) {
	for _, fail := range []string{"register", "commit", ""} {
		t.Run(fail, func(t *testing.T) {
			events := []string{}
			ctx := WithBuildArtifactRecorder(context.Background(), func(_ context.Context, job, ref string, done bool) error {
				event := "register"
				if done {
					event = "commit"
				}
				events = append(events, event)
				if event == fail {
					return errors.New("storage unavailable")
				}
				return nil
			})
			err := runBuilderJobWithRetry(ctx, "build", "job", "registry.example/apps/sample:unique", nil, func(context.Context, builderJobAttempt) error { events = append(events, "execute"); return nil })
			testkit.Requiref(t, (err != nil) == (fail != ""), "unexpected result %v", err)
			want := 3
			if fail == "register" {
				want = 1
			}
			testkit.Requiref(t, !(len(events) != want || events[0] != "register" || (want == 3 && (events[1] != "execute" || events[2] != "commit"))), "unsafe ordering: %v", events)
		})
	}
}
