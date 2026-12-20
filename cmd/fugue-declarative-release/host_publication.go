package main

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"

	"fugue/internal/declarativerelease"
)

func productionPlan(registry declarativerelease.Registry, base, head string, changed []string) (declarativerelease.Plan, error) {
	if !containsPath(changed, declarativerelease.HostIntentPath) {
		return declarativerelease.BuildPlan(registry, base, head, changed)
	}
	var intents [2]declarativerelease.HostPublication
	for i, commit := range []string{base, head} {
		data, err := boundedExternal(context.Background(), nil, 4096, "git", "show", commit+":"+declarativerelease.HostIntentPath)
		if err != nil {
			return declarativerelease.Plan{}, fmt.Errorf("read host publication at %s: %w", commit, err)
		}
		intents[i], err = declarativerelease.DecodeHostPublication(data)
		if err != nil {
			return declarativerelease.Plan{}, err
		}
	}
	// Use the Linux build and its non-test go:embed inputs on every planner OS.
	// A package directory prefix would also select unrelated subpackages,
	// build-tagged files, manifests, or a cluster-only command.
	files, err := boundedExternal(context.Background(), nil, 4<<20, "env", "GOOS=linux", "CGO_ENABLED=0", "GOARCH="+intents[1].Arch,
		"go", "list", "-deps", "-f", `{{if and .Module .Module.Main}}{{$dir := .Dir}}{{range .GoFiles}}{{printf "%s/%s\n" $dir .}}{{end}}{{range .EmbedFiles}}{{printf "%s/%s\n" $dir .}}{{end}}{{end}}`,
		"./cmd/fugue-edge", "./cmd/fugue-edge-host", "./cmd/fugue-dns")
	if err != nil {
		return declarativerelease.Plan{}, fmt.Errorf("list host package sources: %w", err)
	}
	root, err := filepath.Abs(".")
	if err != nil {
		return declarativerelease.Plan{}, err
	}
	compiled := make(map[string]bool)
	for _, name := range strings.Split(string(files), "\n") {
		if name == "" {
			continue
		}
		local, err := filepath.Rel(root, name)
		if err != nil || !filepath.IsLocal(local) {
			return declarativerelease.Plan{}, fmt.Errorf("non-local host package input %q", name)
		}
		compiled[filepath.ToSlash(local)] = true
	}
	return declarativerelease.BuildHostPlan(registry, base, head, changed, intents[0], intents[1], compiled)
}
