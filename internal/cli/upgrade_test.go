package cli

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestExplicitVersionCheckWaitsForSlowMetadata(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
			return
		case <-time.After(1400 * time.Millisecond):
			fmt.Fprint(w, `{"tag_name":"v1.2.4"}`)
		}
	}))
	defer server.Close()
	t.Setenv("FUGUE_RELEASE_API_URL", server.URL)
	out, _ := mustRunCLI(t, "version", "--check-latest")
	testkit.ContainsAll(t, out, "latest_version=v1.2.4")
}

func TestFailedUpdateReminderBacksOffButAllowsExplicitChecks(t *testing.T) {
	defer overrideCLITestBuildInfo(t, "v1.2.3", "abc123", "")()
	overrideCLIUserCacheDir(t, t.TempDir())
	t.Setenv("FUGUE_SKIP_UPDATE_CHECK", "")
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		fmt.Fprint(w, `{"tag_name":"v1.2.4"}`)
	}))
	defer server.Close()
	t.Setenv("FUGUE_RELEASE_API_URL", server.URL)
	var stdout, stderr bytes.Buffer
	c := newCLI(&stdout, &stderr)
	c.maybeWarnAboutCLIUpdate(nil)
	c.maybeWarnAboutCLIUpdate(nil)
	if calls.Load() != 1 || stderr.Len() != 0 {
		t.Fatalf("failed reminder should stay quiet across commands, calls=%d stderr=%q", calls.Load(), stderr.String())
	}
	cache := testkit.Must(loadCLIUpdateCheckCache())(t)
	if cacheValidForCurrentCLI(cache, cache.Repo, cache.CurrentVersion, cliNow().Add(time.Hour)) {
		t.Fatal("failure must expire sooner than a successful check")
	}
	out, _ := mustRunCLI(t, "version", "--check-latest")
	testkit.ContainsAll(t, out, "latest_version=v1.2.4")
}

func TestRunVersionCheckLatestShowsAvailableRelease(t *testing.T) {
	restore := overrideCLITestBuildInfo(t, "v1.2.3", "abc123", "2026-04-15T00:00:00Z")
	defer restore()
	server := newCLIReleaseTestServer(t, "v1.2.4", []byte("new-binary"))
	defer server.Close()
	t.Setenv("FUGUE_RELEASE_API_URL", server.URL)
	overrideCLIUserCacheDir(t, t.TempDir())
	out, _ := mustRunCLI(t, "version", "--check-latest")
	testkit.ContainsAll(t, out, "version=v1.2.3", "commit=abc123", "built_at=2026-04-15T00:00:00Z", "latest_version=v1.2.4", "update_available=true")
}

func TestRunRootVersionFlagShowsBuildInfo(t *testing.T) {
	restore := overrideCLITestBuildInfo(t, "v1.2.3", "abc123", "2026-04-15T00:00:00Z")
	defer restore()
	stdoutStr, stderrStr := mustRunCLI(t, "--version")
	testkit.Equal(t, stderrStr, "", "expected --version to keep stderr quiet, got")
	out := stdoutStr
	testkit.ContainsAll(t, out, "version=v1.2.3", "commit=abc123", "built_at=2026-04-15T00:00:00Z")
}

func TestRunUpgradeCheckShowsFromAndToVersions(t *testing.T) {
	restore := overrideCLITestBuildInfo(t, "v1.2.3", "abc123", "2026-04-15T00:00:00Z")
	defer restore()
	server := newCLIReleaseTestServer(t, "v1.2.4", []byte("new-binary"))
	defer server.Close()
	t.Setenv("FUGUE_RELEASE_API_URL", server.URL)
	overrideCLIUserCacheDir(t, t.TempDir())
	out, _ := mustRunCLI(t, "upgrade", "--check")
	testkit.ContainsAll(t, out, "from_version=v1.2.3", "to_version=v1.2.4", "status=available")
}

func TestRunUpgradeCheckTreatsDevBuildAsUpgradeable(t *testing.T) {
	restore := overrideCLITestBuildInfo(t, "dev-deadbeef", "deadbeef", "2026-04-15T00:00:00Z")
	defer restore()
	server := newCLIReleaseTestServer(t, "v1.2.4", []byte("new-binary"))
	defer server.Close()
	t.Setenv("FUGUE_RELEASE_API_URL", server.URL)
	overrideCLIUserCacheDir(t, t.TempDir())
	out, _ := mustRunCLI(t, "upgrade", "--check")
	testkit.ContainsAll(t, out, "from_version=dev-deadbeef", "to_version=v1.2.4", "status=available")
}

func TestRunUpgradeReplacesCurrentBinary(t *testing.T) {
	restore := overrideCLITestBuildInfo(t, "v1.2.3", "abc123", "2026-04-15T00:00:00Z")
	defer restore()
	restorePlatform := overrideCLIPlatform(t, "linux", "amd64")
	defer restorePlatform()
	server := newCLIReleaseTestServer(t, "v1.2.4", []byte("new-binary"))
	defer server.Close()
	t.Setenv("FUGUE_RELEASE_API_URL", server.URL)
	overrideCLIUserCacheDir(t, t.TempDir())
	executablePath := filepath.Join(t.TempDir(), "fugue")
	mustNoErr(t, os.WriteFile(executablePath, []byte("old-binary"), 0o755))
	restoreExecutable := overrideCLIExecutablePath(t, executablePath)
	defer restoreExecutable()
	resolvedExecutablePath := testkit.Must(resolveCLIExecutableDestination())(t)
	stdoutStr, _ := mustRunCLI(t, "upgrade")
	installed := testkit.Must(os.ReadFile(executablePath))(t)
	testkit.Requiref(t, string(installed) == "new-binary", "expected upgraded executable contents, got %q", string(installed))
	out := stdoutStr
	testkit.ContainsAll(t, out, "from_version=v1.2.3", "to_version=v1.2.4", "status=upgraded", "binary_path="+resolvedExecutablePath)
}

func TestMaybeWarnAboutCLIUpdatePrintsOncePerCacheWindow(t *testing.T) {
	t.Setenv("FUGUE_SKIP_UPDATE_CHECK", "")
	restore := overrideCLITestBuildInfo(t, "v1.2.3", "abc123", "2026-04-15T00:00:00Z")
	defer restore()
	server := newCLIReleaseTestServer(t, "v1.2.4", []byte("new-binary"))
	defer server.Close()
	t.Setenv("FUGUE_RELEASE_API_URL", server.URL)
	overrideCLIUserCacheDir(t, t.TempDir())
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	cli := newCLI(&stdout, &stderr)
	root := cli.newRootCommand()
	projectCmd, _ := testkit.Must2(root.Find([]string{"project"}))(t)
	cli.maybeWarnAboutCLIUpdate(projectCmd)
	if got := stderr.String(); !strings.Contains(got, "A new fugue CLI is available: v1.2.3 -> v1.2.4. Run 'fugue upgrade' to update.") {
		t.Fatalf("expected update reminder, got %q", got)
	}
	stderr.Reset()
	cli.maybeWarnAboutCLIUpdate(projectCmd)
	testkit.Equal(t, stderr.String(), "", "expected cached reminder to stay quiet, got")
}

func newCLIReleaseTestServer(t *testing.T, latestVersion string, binaryPayload []byte) *httptest.Server {
	t.Helper()
	archiveName := "fugue_linux_amd64.tar.gz"
	archiveBytes := buildCLITarGz(t, "fugue", binaryPayload)
	checksum := sha256Hex(t, archiveBytes)
	mux := http.NewServeMux()
	var server *httptest.Server
	mux.HandleFunc("/repos/yym68686/fugue/releases/latest", func(w http.ResponseWriter, r *http.Request) {
		payload := githubReleasePayload{TagName: latestVersion, HTMLURL: "https://github.com/yym68686/fugue/releases/tag/" + latestVersion, Assets: []githubReleaseAsset{{Name: archiveName, BrowserDownloadURL: server.URL + "/downloads/" + archiveName}, {Name: cliChecksumsAssetName, BrowserDownloadURL: server.URL + "/downloads/" + cliChecksumsAssetName}}}
		w.Header().Set("Content-Type", "application/json")
		mustNoErr(t, json.NewEncoder(w).Encode(payload))
	})
	mux.HandleFunc("/downloads/"+archiveName, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(archiveBytes)
	})
	mux.HandleFunc("/downloads/"+cliChecksumsAssetName, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = fmt.Fprintf(w, "%s  %s\n", checksum, archiveName)
	})
	server = httptest.NewServer(mux)
	return server
}

func buildCLITarGz(t *testing.T, fileName string, payload []byte) []byte {
	t.Helper()
	var compressed bytes.Buffer
	gzipWriter := gzip.NewWriter(&compressed)
	tarWriter := tar.NewWriter(gzipWriter)
	header := &tar.Header{Name: fileName, Mode: 0o755, Size: int64(len(payload))}
	mustNoErr(t, tarWriter.WriteHeader(header))
	testkit.NoErr(t, testkit.Err(tarWriter.Write(payload)), "write tar payload")
	mustNoErr(t, tarWriter.Close())
	mustNoErr(t, gzipWriter.Close())
	return compressed.Bytes()
}

func sha256Hex(t *testing.T, payload []byte) string {
	t.Helper()
	filePath := filepath.Join(t.TempDir(), "payload.bin")
	mustNoErr(t, os.WriteFile(filePath, payload, 0o644))
	checksum := testkit.Must(sha256File(filePath))(t)
	return checksum
}

func overrideCLITestBuildInfo(t *testing.T, version, commit, builtAt string) func() {
	t.Helper()
	previousVersion := buildVersion
	previousCommit := buildCommit
	previousBuiltAt := buildTime
	buildVersion = version
	buildCommit = commit
	buildTime = builtAt
	return func() {
		buildVersion = previousVersion
		buildCommit = previousCommit
		buildTime = previousBuiltAt
	}
}

func overrideCLIUserCacheDir(t *testing.T, cacheDir string) {
	t.Helper()
	previous := cliUserCacheDir
	cliUserCacheDir = func() (string, error) { return cacheDir, nil }
	t.Cleanup(func() { cliUserCacheDir = previous })
}

func overrideCLIPlatform(t *testing.T, goos, goarch string) func() {
	t.Helper()
	previousOS := cliOS
	previousArch := cliArch
	cliOS = goos
	cliArch = goarch
	return func() {
		cliOS = previousOS
		cliArch = previousArch
	}
}

func overrideCLIExecutablePath(t *testing.T, executablePath string) func() {
	t.Helper()
	previous := cliExecutablePath
	cliExecutablePath = func() (string, error) { return executablePath, nil }
	return func() { cliExecutablePath = previous }
}

func TestReleaseOriginAndCredentials(t *testing.T) {
	t.Setenv("FUGUE_RELEASE_GITHUB_TOKEN", "")
	t.Setenv("GITHUB_TOKEN", "github-only")
	t.Setenv("FUGUE_RELEASE_API_URL", "")
	t.Setenv("FUGUE_INSTALL_REPO", "")
	if cliReleaseAPIBaseURL() != defaultCLIReleaseAPIBaseURL {
		t.Fatal("the published CLI must query Forge")
	}
	t.Setenv("FUGUE_INSTALL_REPO", "example/fork")
	if cliReleaseAPIBaseURL() != githubReleaseAPIBaseURL {
		t.Fatal("an explicit GitHub fork must continue to work")
	}
	endpoint, err := http.NewRequest(http.MethodGet, githubReleaseAPIBaseURL, nil)
	mustNoErr(t, err)
	if cliReleaseAuthToken(endpoint.URL) != "github-only" {
		t.Fatal("GitHub token not applied to GitHub API")
	}
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Error("forwarded GitHub token to external release provider")
		}
		if r.URL.Path != "/api/v1/repos/example/fork/releases/tags/v1.0.0" {
			t.Errorf("wrong tag URL %s", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"tag_name":"v1.0.0","assets":[]}`))
	}))
	defer service.Close()
	t.Setenv("FUGUE_RELEASE_API_URL", service.URL+"/api/v1/")
	info, err := fetchCLIRelease(t.Context(), "1.0.0")
	if err != nil || info.TagName != "v1.0.0" {
		t.Fatalf("expected Forge tag metadata: %+v %v", info, err)
	}
}
