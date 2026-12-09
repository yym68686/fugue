package sourceimport

import (
	"fugue/internal/testkit"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestAnalyzeSystemPackagesInfersGitFromPythonImports(t *testing.T) {
	t.Parallel()

	repoDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(repoDir, "app.py"), []byte(`from git import Repo

def clone(url, dst):
    return Repo.clone_from(url, dst)
`), 0o644); err != nil {
		t.Fatalf("write app.py: %v", err)
	}

	analysis, err := analyzeSystemPackages(repoDir, ".")
	mustNoErr(t, err)
	if got, want := analysis.Packages, []string{"git"}; !slices.Equal(got, want) {
		t.Fatalf("unexpected inferred packages: got %v want %v", got, want)
	}
}

func TestAnalyzeSystemPackagesInfersKnownCommandsAcrossLanguages(t *testing.T) {
	t.Parallel()

	repoDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(repoDir, "worker.ts"), []byte(`import { spawn } from "node:child_process";

export function probe(input: string) {
  return spawn("ffprobe", ["-v", "error", input]);
}
`), 0o644); err != nil {
		t.Fatalf("write worker.ts: %v", err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "sync.go"), []byte(`package main

import "os/exec"

func main() {
  exec.Command("git", "status")
}
`), 0o644); err != nil {
		t.Fatalf("write sync.go: %v", err)
	}

	analysis, err := analyzeSystemPackages(repoDir, ".")
	mustNoErr(t, err)
	if got, want := analysis.Packages, []string{"ffmpeg", "git"}; !slices.Equal(got, want) {
		t.Fatalf("unexpected inferred packages: got %v want %v", got, want)
	}
}

func TestBuildBuildpacksSystemPackageOverlayFilesGeneratesAptfileWhenMissing(t *testing.T) {
	t.Parallel()

	repoDir := t.TempDir()
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "app.py"), []byte("from git import Repo\n"), 0o644))

	files, analysis, err := buildBuildpacksSystemPackageOverlayFiles(repoDir, ".")
	mustNoErr(t, err)
	testkit.Require(t, !analysis.HasExplicitBuildpackApt, "expected generated overlay path, not explicit Aptfile")
	if len(files) != 1 {
		t.Fatalf("expected one overlay file, got %d", len(files))
	}
	if files[0].RelativePath != "Aptfile" {
		t.Fatalf("expected Aptfile overlay, got %q", files[0].RelativePath)
	}
	testkit.Require(t, files[0].OnlyIfMissing, "expected generated Aptfile overlay to only write when missing")
	if strings.TrimSpace(files[0].Content) != "git" {
		t.Fatalf("expected generated Aptfile to contain git, got %q", files[0].Content)
	}
}

func TestBuildBuildpacksSystemPackageOverlayFilesSkipsExplicitAptfile(t *testing.T) {
	t.Parallel()

	repoDir := t.TempDir()
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "Aptfile"), []byte("git\n"), 0o644))
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "app.py"), []byte("from git import Repo\n"), 0o644))

	files, analysis, err := buildBuildpacksSystemPackageOverlayFiles(repoDir, ".")
	mustNoErr(t, err)
	testkit.Require(t, analysis.HasExplicitBuildpackApt, "expected explicit Aptfile to be detected")
	if len(files) != 0 {
		t.Fatalf("expected no generated overlay files when Aptfile exists, got %d", len(files))
	}
}

func TestBuildBuildpacksSystemPackageOverlayFilesAddsNodeRuntimeContract(t *testing.T) {
	t.Parallel()

	repoDir := t.TempDir()
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "package.json"), []byte(`{"engines":{"node":">=20"}}`), 0o644))

	files, analysis, err := buildBuildpacksSystemPackageOverlayFilesForProvider(repoDir, ".", "nodejs")
	mustNoErr(t, err)
	if got, want := analysis.Packages, []string{"libatomic1"}; !slices.Equal(got, want) {
		t.Fatalf("unexpected Node runtime packages: got %v want %v", got, want)
	}
	testkit.Requiref(t, !(len(files) != 1 || files[0].RelativePath != "Aptfile" || strings.TrimSpace(files[0].Content) != "libatomic1" || !files[0].OnlyIfMissing), "unexpected Node runtime overlay: %+v", files)
}

func TestBuildBuildpacksSystemPackageOverlayFilesExtendsExplicitAptfileForNode(t *testing.T) {
	t.Parallel()

	repoDir := t.TempDir()
	original := "# application packages\ngit\n"
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "Aptfile"), []byte(original), 0o644))

	files, analysis, err := buildBuildpacksSystemPackageOverlayFilesForProvider(repoDir, ".", "nodejs")
	mustNoErr(t, err)
	testkit.Requiref(t, !(!analysis.HasExplicitBuildpackApt || len(files) != 1 || files[0].OnlyIfMissing), "unexpected explicit Aptfile overlay: analysis=%+v files=%+v", analysis, files)
	if files[0].Content != original+"libatomic1\n" {
		t.Fatalf("explicit Aptfile was not preserved while adding the runtime contract: %q", files[0].Content)
	}

	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "Aptfile"), []byte("libatomic1=12.3\n"), 0o644))
	files, _, err = buildBuildpacksSystemPackageOverlayFilesForProvider(repoDir, ".", "nodejs")
	mustNoErr(t, err)
	testkit.Requiref(t, len(files) == 0, "already complete Aptfile was rewritten: %+v", files)
}
