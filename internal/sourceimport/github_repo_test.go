package sourceimport

import (
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestGitHubBuilderChecksOutPinnedTreeAfterBranchAdvances(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is required")
	}
	t.Setenv("GIT_ALLOW_PROTOCOL", "file")
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_AUTHOR_NAME", "Fixture")
	t.Setenv("GIT_AUTHOR_EMAIL", "fixture@example.invalid")
	t.Setenv("GIT_COMMITTER_NAME", "Fixture")
	t.Setenv("GIT_COMMITTER_EMAIL", "fixture@example.invalid")

	root := t.TempDir()
	git := func(args ...string) string {
		t.Helper()
		out, err := exec.Command("git", args...).CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	write := func(dir, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, "input.txt"), []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
		git("-C", dir, "add", "input.txt")
	}
	checkFile := func(path, want string) {
		t.Helper()
		got, err := os.ReadFile(path)
		if err != nil || string(got) != want {
			t.Fatalf("read %s: got %q, %v; want %q", path, got, err, want)
		}
	}
	fileURL := func(dir string) string { return (&url.URL{Scheme: "file", Path: dir}).String() }
	dep, origin := filepath.Join(root, "dependency"), filepath.Join(root, "origin")
	git("init", "-q", "-b", "main", dep)
	write(dep, "pinned dependency")
	git("-C", dep, "commit", "-qm", "Pin dependency")
	depCommit := git("-C", dep, "rev-parse", "HEAD")
	git("init", "-q", "-b", "main", origin)
	git("-C", origin, "submodule", "add", "--", "../dependency", "dep")
	write(origin, "pinned source")
	git("-C", origin, "commit", "-qm", "Select input")
	pinned := git("-C", origin, "rev-parse", "HEAD")

	write(dep, "newer dependency")
	git("-C", dep, "commit", "-qm", "Advance dependency")
	git("-C", filepath.Join(origin, "dep"), "pull", "--ff-only")
	git("-C", origin, "add", "dep")
	write(origin, "newer source")
	git("-C", origin, "commit", "-qm", "Advance while queued")

	run := func(repoURL, sha, dst string) (string, error) {
		t.Helper()
		init := buildGitCloneInitContainers(repoURL, "main", sha, "")
		if len(init) != 1 || init[0]["name"] != "git-checkout" {
			t.Fatalf("expected a single pinned checkout init container: %#v", init)
		}
		args := init[0]["command"].([]string)
		args[len(args)-2] = dst
		cmd := exec.Command(args[0], args[1:]...)
		cmd.Env = os.Environ()
		for _, entry := range init[0]["env"].([]map[string]any) {
			cmd.Env = append(cmd.Env, entry["name"].(string)+"="+entry["value"].(string))
		}
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	builder := filepath.Join(root, "builder with spaces")
	if output, err := run(fileURL(origin), pinned, builder); err != nil {
		t.Fatalf("builder could not materialize pinned commit: %v\n%s", err, output)
	} else if !strings.Contains(output, "Fugue checked out pinned Git commit "+pinned) {
		t.Fatalf("missing exact checkout evidence: %s", output)
	}
	if got := git("-C", builder, "rev-parse", "HEAD"); got != pinned {
		t.Fatalf("built %s instead of %s", got, pinned)
	}
	if got := git("-C", filepath.Join(builder, "dep"), "rev-parse", "HEAD"); got != depCommit {
		t.Fatalf("used submodule %s instead of %s", got, depCommit)
	}
	checkFile(filepath.Join(builder, "input.txt"), "pinned source")
	checkFile(filepath.Join(builder, "dep", "input.txt"), "pinned dependency")
	missingDir := filepath.Join(root, "missing")
	if output, err := run(fileURL(origin), strings.Repeat("1", 40), missingDir); err == nil || strings.Contains(output, "Fugue checked out") {
		t.Fatalf("unavailable commit must fail without a checkout receipt: %v\n%s", err, output)
	}
	if _, err := os.Stat(filepath.Join(missingDir, "input.txt")); !os.IsNotExist(err) {
		t.Fatalf("unavailable commit must not materialize branch contents: %v", err)
	}
}

func TestGitHubBuilderCheckoutCredentialIsScopedAndNotInArgv(t *testing.T) {
	const token = "fixture-token"
	for _, sha := range []string{strings.Repeat("a", 40), ""} {
		init := buildGitCloneInitContainers("https://github.com/example/repo.git", "main", sha, token)
		command := strings.Join(init[0]["command"].([]string), " ")
		header := gitHubAuthHeader(token)
		if strings.Contains(command, token) || strings.Contains(command, header) {
			t.Fatal("GitHub credential appeared in command arguments")
		}
		env := map[string]string{}
		for _, entry := range init[0]["env"].([]map[string]any) {
			env[entry["name"].(string)] = entry["value"].(string)
		}
		if env["GIT_CONFIG_COUNT"] != "1" || env["GIT_CONFIG_KEY_0"] != "http.https://github.com/.extraheader" || env["GIT_CONFIG_VALUE_0"] != header {
			t.Fatal("GitHub fetch and submodule commands need the scoped credential")
		}
		if sha == "" && (init[0]["name"] != "git-clone" || !strings.Contains(command, "--branch main")) {
			t.Fatal("the unpinned branch clone path changed")
		}
	}
}
