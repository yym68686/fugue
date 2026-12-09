package cli

import (
	"bytes"
	"fugue/internal/testkit"
	"testing"
)

func mustRunCLI(t testing.TB, args ...string) (string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	if err := runWithStreams(args, &stdout, &stderr); err != nil {
		t.Fatalf("run %v: %v (stderr=%s)", args, err, stderr.String())
	}
	return stdout.String(), stderr.String()
}

func runCLICapture(args ...string) (string, string, error) {
	var stdout, stderr bytes.Buffer
	err := runWithStreams(args, &stdout, &stderr)
	return stdout.String(), stderr.String(), err
}

func mustNoErr(t testing.TB, err error) {
	t.Helper()
	testkit.Require(t, err == nil, err)
}
