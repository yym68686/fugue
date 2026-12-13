package declarativerelease

import (
	"errors"
	"fugue/internal/testkit"
	"gopkg.in/yaml.v3"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestGuardianStepRetainsBothResultsWithoutShellRecovery(t *testing.T) {
	raw := testkit.Must(os.ReadFile("../../.github/actions/deploy-declarative-component/action.yml"))(t)
	var action struct {
		Runs struct {
			Steps []struct {
				ID, If, Run string
				Continue    bool `yaml:"continue-on-error"`
				Env, With   map[string]string
			}
		}
	}
	mustNoErr(t, yaml.Unmarshal(raw, &action))
	writers, uploads := 0, 0
	for _, step := range action.Runs.Steps {
		if strings.Contains(step.With["name"], "-terminal-") && step.If == "always()" {
			testkit.ContainsAll(t, step.With["path"], "-terminal-report.json", "-execution-result.json")
			uploads++
		}
		if step.ID != "execute_guardian" {
			testkit.NotContainsAny(t, step.Run, "adopt-committed-monitor", "guardian-submit")
			continue
		}
		writers++
		if step.Continue || step.If != "steps.delivery.outputs.writer == 'guardian'" {
			t.Fatal("Guardian errors must fail the component job")
		}
		for _, rc := range []string{"0", "1"} {
			dir := t.TempDir()
			tool := filepath.Join(dir, "submit")
			mustNoErr(t, os.WriteFile(tool, []byte(`#!/bin/sh
set -eu
test "$1" = guardian-submit && test "$2" = plan || exit 13
printf 'attempt' >"$3"
printf 'serving'
exit "$RC"
`), 0700))
			cmd := exec.Command("bash", "-c", step.Run)
			cmd.Dir = dir
			cmd.Env = []string{"RELEASE_TOOL=" + tool, "EXECUTION=plan", "REPORT=report", "RESULT=result", "RC=" + rc}
			err := cmd.Run()
			var exit *exec.ExitError
			if rc == "0" && err != nil || rc == "1" && (!errors.As(err, &exit) || exit.ExitCode() != 1) {
				t.Fatalf("Guardian returned %s, action returned %v", rc, err)
			}
			for file, want := range map[string]string{"report": "attempt", "result": "serving"} {
				if got := string(testkit.Must(os.ReadFile(filepath.Join(dir, file)))(t)); got != want {
					t.Fatalf("%s lost or overwritten: %s", file, got)
				}
			}
		}
	}
	if writers != 1 || uploads != 1 {
		t.Fatalf("Guardian steps %d, uploads %d", writers, uploads)
	}
}

func TestWorkerObservationCannotTurnFailedPrepareIntoRelease(t *testing.T) {
	raw, err := os.ReadFile("../../.github/actions/deploy-declarative-component/action.yml")
	mustNoErr(t, err)
	var action struct {
		Runs struct {
			Steps []struct{ ID, If, Run, Name, Uses string }
		}
	}
	mustNoErr(t, yaml.Unmarshal(raw, &action))
	var prepare, observed, uploaded bool
	for _, step := range action.Runs.Steps {
		switch {
		case step.ID == "prepare":
			prepare = true
			for _, rc := range []string{"0", "1", "78"} {
				dir := t.TempDir()
				write := func(name, body string) string {
					p := filepath.Join(dir, name)
					mustNoErr(t, os.WriteFile(p, []byte(body), 0700))
					return p
				}
				write("go", "#!/bin/sh\nexit 0\n")
				release := write("release", "#!/bin/sh\nexit \"$RC\"\n")
				out := write("outputs", "")
				cmd := exec.Command("bash", "-c", step.Run)
				cmd.Env = []string{"PATH=" + dir + ":" + os.Getenv("PATH"), "RELEASE_TOOL=" + release, "PLAN=p", "RECEIPT=a", "COMPONENT=c", "EXECUTION=e", "REPORT=" + filepath.Join(dir, "outcome", "report.json"), "GITHUB_OUTPUT=" + out, "RC=" + rc}
				msg, err := cmd.CombinedOutput()
				var exit *exec.ExitError
				testkit.Requiref(t, !((rc == "0") != (err == nil) || (rc == "1" || rc == "78") && (!errors.As(err, &exit) || exit.ExitCode() != map[string]int{"1": 1, "78": 78}[rc])), "prepare %s: %v %s", rc, err, msg)
				v, err := os.ReadFile(out)
				testkit.Requiref(t, !(err != nil || (rc == "78" && string(v) != "mixed_activation=true\n") || (rc != "78" && len(v) != 0)), "wrong diagnostic routing for %s: %q %v", rc, v, err)
			}
		case step.ID == "mixed_members":
			observed = prepare && step.If == "failure() && steps.prepare.outcome == 'failure' && steps.prepare.outputs.mixed_activation == 'true'" &&
				strings.Count(step.Run, "worker-front-preflight") == 1 && !strings.Contains(step.Run, "guardian-submit")
		case step.Name == "Preserve the read-only mixed Worker observation":
			uploaded = observed && step.If == "failure() && steps.mixed_members.outcome == 'success'" && strings.HasPrefix(step.Uses, "actions/upload-artifact@")
		}
	}
	testkit.Require(t, !(!prepare || !observed || !uploaded), "mixed-member observation is not bound to a failed prewrite")
}
