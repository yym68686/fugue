package model

import (
	"net/url"
	"strings"
)

// GitHubRepositoryKey preserves GitHub's repository identity (including
// punctuation), while folding equivalent supported URL forms.
func GitHubRepositoryKey(source *AppSource) string {
	if source == nil || !IsGitHubAppSourceType(source.Type) {
		return ""
	}
	raw := strings.TrimSpace(source.RepoURL)
	if strings.HasPrefix(raw, "git@github.com:") {
		raw = "https://github.com/" + strings.TrimPrefix(raw, "git@github.com:")
	} else if !strings.Contains(raw, "://") {
		raw = "https://github.com/" + strings.Trim(raw, "/")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || !strings.EqualFold(u.Host, "github.com") ||
		u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return ""
	}
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(parts) != 2 {
		return ""
	}
	owner, repo := strings.ToLower(parts[0]), strings.TrimSuffix(strings.ToLower(parts[1]), ".git")
	if owner == "" || repo == "" {
		return ""
	}
	return owner + "/" + repo
}

func GitHubBranchKey(branch string) string {
	return strings.TrimPrefix(strings.TrimSpace(branch), "refs/heads/")
}
