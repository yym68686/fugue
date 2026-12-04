package sourceimport

import (
	"context"
	"encoding/base64"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"fugue/internal/model"
)

type clonedGitHubRepo struct {
	RepoOwner         string
	RepoName          string
	RepoDir           string
	Branch            string
	CommitSHA         string
	CommitCommittedAt string
	DefaultAppName    string
}

const gitHubAuthConfigKey = "http.https://github.com/.extraheader"

func gitHubAuthHeader(repoAuthToken string) string {
	repoAuthToken = strings.TrimSpace(repoAuthToken)
	if repoAuthToken == "" {
		return ""
	}
	return "AUTHORIZATION: basic " + base64.StdEncoding.EncodeToString([]byte("x-access-token:"+repoAuthToken))
}

func gitHubAuthConfigArgs(repoAuthToken string) []string {
	if header := gitHubAuthHeader(repoAuthToken); header != "" {
		return []string{"-c", gitHubAuthConfigKey + "=" + header}
	}
	return nil
}

func gitCommandArgsWithGitHubAuth(repoAuthToken string, args ...string) []string {
	return append(gitHubAuthConfigArgs(repoAuthToken), args...)
}

func gitCommandEnv() map[string]string {
	return map[string]string{
		"GIT_TERMINAL_PROMPT": "0",
	}
}

// The controller has already resolved the source SHA. Fetch that object rather
// than cloning the branch tip again, which may have changed while queued. Only
// initialize submodules after checking out the pinned tree and its gitlinks.
const pinnedGitHubCheckout = `set -eu
repo_url=$1
repo_dir=$2
commit=$3
case "$commit" in
  *[!0-9a-f]*|'') echo >&2 'invalid pinned Git commit ID'; exit 1 ;;
esac
if [ "${#commit}" -ne 40 ]; then
  echo >&2 'invalid pinned Git commit ID'
  exit 1
fi
git init -q -- "$repo_dir"
git -C "$repo_dir" remote add -- origin "$repo_url"
git -C "$repo_dir" fetch --no-tags --no-recurse-submodules --depth=1 origin "$commit"
actual=$(git -C "$repo_dir" rev-parse --verify 'FETCH_HEAD^{commit}')
if [ "$actual" != "$commit" ]; then
  echo >&2 'fetched Git commit does not match pinned commit'
  exit 1
fi
git -C "$repo_dir" checkout --quiet --detach "$actual"
git -C "$repo_dir" submodule update --init --recursive --depth 1 --checkout
printf 'Fugue checked out pinned Git commit %s\n' "$actual"
`

func buildGitCloneInitContainers(repoURL, branch, commitSHA, repoAuthToken string) []map[string]any {
	const repoDir = "/workspace/repo"
	name := "git-clone"
	var command []string
	env := []map[string]any{{"name": "GIT_TERMINAL_PROMPT", "value": "0"}}
	if commit := strings.TrimSpace(commitSHA); commit != "" {
		name = "git-checkout"
		command = []string{"/bin/sh", "-c", pinnedGitHubCheckout, "fugue-git-checkout", repoURL, repoDir, commit}
	} else {
		command = append([]string{"git"}, gitCloneArgs(repoURL, repoDir, branch)...)
	}
	if header := gitHubAuthHeader(repoAuthToken); header != "" {
		// Pass the same GitHub-scoped credential to fetch and recursive submodule
		// Git processes without putting it in command arguments or .git/config.
		env = append(env,
			map[string]any{"name": "GIT_CONFIG_COUNT", "value": "1"},
			map[string]any{"name": "GIT_CONFIG_KEY_0", "value": gitHubAuthConfigKey},
			map[string]any{"name": "GIT_CONFIG_VALUE_0", "value": header},
		)
	}
	return []map[string]any{{
		"name":         name,
		"image":        defaultGitCloneImage,
		"command":      command,
		"env":          env,
		"volumeMounts": []map[string]any{{"name": "workspace", "mountPath": "/workspace"}},
	}}
}

func (i *Importer) cloneGitHubRepo(ctx context.Context, repoURL, repoAuthToken, branch, tempPrefix string) (clonedGitHubRepo, error) {
	owner, repo, err := parseGitHubRepoURL(repoURL)
	if err != nil {
		return clonedGitHubRepo{}, err
	}

	if err := os.MkdirAll(i.WorkDir, 0o755); err != nil {
		return clonedGitHubRepo{}, fmt.Errorf("create import work dir: %w", err)
	}

	if strings.TrimSpace(tempPrefix) == "" {
		tempPrefix = "github-import-*"
	}
	repoDir, err := os.MkdirTemp(i.WorkDir, tempPrefix)
	if err != nil {
		return clonedGitHubRepo{}, fmt.Errorf("create import temp dir: %w", err)
	}

	args := gitCommandArgsWithGitHubAuth(repoAuthToken, gitCloneArgs(repoURL, repoDir, branch)...)
	if output, err := runCombinedOutputWithEnv(ctx, "", gitCommandEnv(), "git", args...); err != nil {
		_ = os.RemoveAll(repoDir)
		return clonedGitHubRepo{}, fmt.Errorf("git clone: %w: %s", err, strings.TrimSpace(string(output)))
	}

	checkedOutBranch, err := gitOutput(ctx, repoDir, "rev-parse", "--abbrev-ref", "HEAD")
	if err != nil {
		_ = os.RemoveAll(repoDir)
		return clonedGitHubRepo{}, err
	}
	commitSHA, err := gitOutput(ctx, repoDir, "rev-parse", "HEAD")
	if err != nil {
		_ = os.RemoveAll(repoDir)
		return clonedGitHubRepo{}, err
	}
	commitCommittedAt, err := gitOutput(ctx, repoDir, "show", "-s", "--format=%cI", "HEAD")
	if err != nil {
		commitCommittedAt = ""
	}
	if err := checkBuildInput(ctx, commitSHA); err != nil {
		_ = os.RemoveAll(repoDir)
		return clonedGitHubRepo{}, err
	}

	return clonedGitHubRepo{
		RepoOwner:         owner,
		RepoName:          repo,
		RepoDir:           repoDir,
		Branch:            checkedOutBranch,
		CommitSHA:         commitSHA,
		CommitCommittedAt: commitCommittedAt,
		DefaultAppName:    model.Slugify(repo),
	}, nil
}

func releaseClonedRepo(repo clonedGitHubRepo) {
	if strings.TrimSpace(repo.RepoDir) == "" {
		return
	}
	_ = os.RemoveAll(repo.RepoDir)
}

func defaultImportedImageRef(registryPushBase, imageRepository string, repo clonedGitHubRepo, imageNameSuffix string, jobLabels map[string]string) string {
	imageRepository = strings.Trim(strings.TrimSpace(imageRepository), "/")
	if imageRepository == "" {
		imageRepository = "fugue-apps"
	}
	repoPath := model.Slugify(repo.RepoOwner) + "-" + model.Slugify(repo.RepoName)
	if suffix := model.SlugifyOptional(imageNameSuffix); suffix != "" {
		repoPath += "-" + suffix
	}
	tag := operationScopedBuildTag("git-"+shortCommit(repo.CommitSHA), jobLabels)
	return fmt.Sprintf("%s/%s/%s:%s", strings.TrimSpace(registryPushBase), imageRepository, repoPath, tag)
}

func normalizeRepoSourceDir(repoDir, sourceDir string) (string, error) {
	sourceDir = strings.TrimSpace(sourceDir)
	if sourceDir == "" {
		return ".", nil
	}
	fullPath, err := secureRepoJoin(repoDir, sourceDir)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(fullPath)
	if err != nil || !info.IsDir() {
		return "", fmt.Errorf("source_dir %q does not exist", sourceDir)
	}
	rel, err := filepath.Rel(repoDir, fullPath)
	if err != nil {
		return "", fmt.Errorf("rel source dir: %w", err)
	}
	rel = filepath.ToSlash(rel)
	if rel == "" {
		return ".", nil
	}
	return rel, nil
}

func relativeImportedSourceDir(repoDir, fullPath string) string {
	rel, err := filepath.Rel(repoDir, fullPath)
	if err != nil {
		return ""
	}
	rel = filepath.ToSlash(rel)
	if rel == "." {
		return ""
	}
	return rel
}
