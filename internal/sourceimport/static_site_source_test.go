package sourceimport

import (
	"fugue/internal/testkit"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDetectAutoImportInputsPrefersReadyBuildOutputOverRootFrontendSource(t *testing.T) {
	repoDir := t.TempDir()
	writeTestFile(t, filepath.Join(repoDir, "index.html"), `<!doctype html><script type="module" src="/index.tsx"></script>`)
	writeTestFile(t, filepath.Join(repoDir, "index.tsx"), `console.log("source")`)
	writeTestFile(t, filepath.Join(repoDir, "package.json"), `{
  "name":"demo",
  "scripts":{"build":"vite build"},
  "dependencies":{"react":"19.0.0","react-dom":"19.0.0"},
  "devDependencies":{"vite":"6.0.0"}
}`)
	writeTestFile(t, filepath.Join(repoDir, "vite.config.ts"), `export default {}`)
	writeTestFile(t, filepath.Join(repoDir, "dist", "index.html"), `<!doctype html><script type="module" src="/assets/app.js"></script>`)

	buildStrategy, sourceDir, dockerfilePath, buildContextDir, err := detectAutoImportInputs(repoDir, "", "", "")
	mustNoErr(t, err)
	testkit.Requiref(t, buildStrategy == "static-site", "expected static-site strategy, got %q", buildStrategy)
	testkit.Requiref(t, sourceDir == "dist", "expected source dir dist, got %q", sourceDir)
	testkit.Requiref(t, !(dockerfilePath != "" || buildContextDir != ""), "expected no dockerfile inputs, got dockerfile=%q context=%q", dockerfilePath, buildContextDir)
}

func TestPlanStaticSiteImportBuildsFrontendSource(t *testing.T) {
	repoDir := t.TempDir()
	writeTestFile(t, filepath.Join(repoDir, "index.html"), `<!doctype html><script type="module" src="/index.tsx"></script>`)
	writeTestFile(t, filepath.Join(repoDir, "index.tsx"), `console.log("source")`)
	writeTestFile(t, filepath.Join(repoDir, "package.json"), `{
  "name":"demo",
  "scripts":{"build":"vite build"},
  "dependencies":{"react":"19.0.0","react-dom":"19.0.0"},
  "devDependencies":{"vite":"6.0.0"}
}`)
	writeTestFile(t, filepath.Join(repoDir, "vite.config.ts"), `export default {}`)

	plan, err := planStaticSiteImport(repoDir, ".")
	mustNoErr(t, err)
	testkit.Requiref(t, plan.SourceDir == "", "expected root source dir to normalize to empty string, got %q", plan.SourceDir)
	testkit.Requiref(t, plan.DetectedProvider == "nodejs", "expected nodejs provider, got %q", plan.DetectedProvider)
	testkit.Requiref(t, plan.DetectedStack == "react", "expected react stack, got %q", plan.DetectedStack)
	testkit.Requiref(t, plan.DockerfilePath == generatedStaticSiteDockerfilePath, "expected generated dockerfile path %q, got %q", generatedStaticSiteDockerfilePath, plan.DockerfilePath)
	testkit.Requiref(t, plan.BuildContextDir == ".", "expected root build context, got %q", plan.BuildContextDir)
	testkit.Requiref(t, len(plan.SourceOverlay) == 2, "expected two overlay files, got %d", len(plan.SourceOverlay))
	content := plan.SourceOverlay[1].Content
	testkit.Requiref(t, strings.Contains(content, "npm run build"), "expected generated dockerfile to run build, got %q", content)
	testkit.Requiref(t, strings.Contains(content, "COPY --from=build /tmp/fugue-static-site/ /usr/share/caddy/"), "expected generated dockerfile to copy built assets into caddy")
}

func TestPlanStaticSiteImportLeavesReadyOutputUnbuilt(t *testing.T) {
	repoDir := t.TempDir()
	writeTestFile(t, filepath.Join(repoDir, "dist", "index.html"), `<!doctype html>`)

	plan, err := planStaticSiteImport(repoDir, "dist")
	mustNoErr(t, err)
	testkit.Requiref(t, plan.SourceDir == "dist", "expected dist source dir, got %q", plan.SourceDir)
	testkit.Requiref(t, plan.DetectedProvider == "", "expected no detected provider for ready static output, got %q", plan.DetectedProvider)
	testkit.Requiref(t, !(plan.DockerfilePath != "" || plan.BuildContextDir != "" || len(plan.SourceOverlay) != 0), "expected direct static packaging plan, got dockerfile=%q context=%q overlays=%d", plan.DockerfilePath, plan.BuildContextDir, len(plan.SourceOverlay))
}

func TestShouldBuildStaticSiteSourceSkipsPlainRootStaticSite(t *testing.T) {
	repoDir := t.TempDir()
	writeTestFile(t, filepath.Join(repoDir, "index.html"), `<!doctype html><script src="/app.js"></script>`)
	writeTestFile(t, filepath.Join(repoDir, "app.js"), `console.log("plain")`)
	writeTestFile(t, filepath.Join(repoDir, "package.json"), `{"name":"demo","scripts":{"lint":"echo ok"}}`)

	testkit.Require(t, !shouldBuildStaticSiteSource(repoDir, "."), "expected plain root static site to skip source build")
}

func writeTestFile(t *testing.T, path, content string) {
	t.Helper()
	mustNoErr(t, os.MkdirAll(filepath.Dir(path), 0o755))
	mustNoErr(t, os.WriteFile(path, []byte(content), 0o644))
}
