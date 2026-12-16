package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"fugue/internal/declarativerelease"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/layout"
	"github.com/google/go-containerregistry/pkg/v1/remote"
)

var registryVerifierPath = "scripts/verify_registry_image.py"

func runBuild(args []string, output io.Writer) error {
	if args[0] == "candidate" && len(args) != 4 {
		return errors.New("usage: fugue-declarative-release candidate PLAN COMPONENT DIRECTORY")
	}
	if args[0] == "build" && len(args) != 5 {
		return errors.New("usage: fugue-declarative-release build PLAN COMPONENT DIRECTORY RECEIPT_FILE")
	}
	plan, err := readPlan(args[1])
	if err != nil {
		return err
	}
	release, err := selectedRelease(plan, args[2])
	if err != nil {
		return err
	}
	if err := verifyReleaseCheckout(plan.HeadSHA); err != nil {
		return err
	}
	for _, filename := range []string{release.Artifact.Dockerfile, registryVerifierPath} {
		info, err := os.Stat(filename)
		if err != nil || !info.Mode().IsRegular() {
			return fmt.Errorf("required build input %q is unavailable", filename)
		}
	}
	if _, err := boundedExternal(context.Background(), nil, 2<<20, "go", "list", release.Artifact.BuildPackage); err != nil {
		return fmt.Errorf("build package is unavailable: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	directory := args[3]
	if args[0] == "candidate" {
		if err := os.Mkdir(directory, 0o700); err != nil {
			return err
		}
		if _, err := boundedExternal(ctx, nil, 4<<20, "docker", buildArguments(release, plan, directory)...); err != nil {
			return fmt.Errorf("component candidate build failed: %w", err)
		}
		_, digest, err := loadCandidate(directory, plan, release.Artifact.Repository)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(output, "Candidate", release.Artifact.Repository, plan.HeadSHA, plan.PlanDigest, digest)
		return err
	}

	// Publishing is a separate, gated job. A rerun or another component in
	// the same lane may already have published a fully verified immutable tag.
	preflightRaw, err := boundedExternal(ctx, nil, 1<<20, "python3", registryVerifierPath,
		"--image", release.Artifact.Repository+":"+plan.HeadSHA,
		"--expected-revision", plan.HeadSHA, "--allow-missing-tag",
		"--timeout-seconds", "18", "--request-timeout-seconds", "5",
		"--max-attempts", "2", "--retry-delay-seconds", "0.1")
	if err != nil {
		return fmt.Errorf("immutable tag preflight failed: %w", err)
	}
	existing, err := decodeTagPreflight(preflightRaw, release.Artifact.Repository+":"+plan.HeadSHA)
	if err != nil {
		return err
	}
	candidate, topDigest, err := loadCandidate(directory, plan, release.Artifact.Repository)
	if err != nil {
		return err
	}
	if existing != nil {
		if existing.Image != release.Artifact.Repository+"@"+topDigest {
			return errors.New("immutable tag already points to a different candidate")
		}
		return emitArtifactReceipt(output, args[4], plan, release.ComponentID, *existing)
	}
	ref, err := name.NewTag(release.Artifact.Repository+":"+plan.HeadSHA, name.StrictValidation)
	if err != nil {
		return err
	}
	if err := remote.WriteIndex(ref, candidate, remote.WithContext(ctx), remote.WithAuthFromKeychain(authn.DefaultKeychain)); err != nil {
		return fmt.Errorf("publish verified candidate: %w", err)
	}
	verificationRaw, err := boundedExternal(ctx, nil, 1<<20, "python3", registryVerifierPath,
		"--image", release.Artifact.Repository+"@"+topDigest,
		"--platform", "linux/amd64", "--expected-revision", plan.HeadSHA,
		"--timeout-seconds", "45", "--request-timeout-seconds", "8",
		"--max-attempts", "3", "--retry-delay-seconds", "0.2")
	if err != nil {
		return fmt.Errorf("immutable artifact verification failed; artifact must be quarantined: %w", err)
	}
	verification, err := declarativerelease.DecodeRegistryVerification(bytes.NewReader(verificationRaw))
	if err != nil {
		return err
	}
	if verification.Image != release.Artifact.Repository+"@"+topDigest {
		return errors.New("registry verification differs from candidate digest")
	}
	return emitArtifactReceipt(output, args[4], plan, release.ComponentID, verification)
}

func verifyReleaseCheckout(expectedSHA string) error {
	headRaw, err := boundedExternal(context.Background(), nil, 32<<10, "git", "rev-parse", "HEAD")
	if err != nil || strings.TrimSpace(string(headRaw)) != expectedSHA {
		return errors.New("release checkout does not match plan head")
	}
	statusRaw, err := boundedExternal(context.Background(), nil, 128<<10, "git", "status", "--porcelain", "--untracked-files=no")
	if err != nil || len(bytes.TrimSpace(statusRaw)) != 0 {
		return errors.New("release checkout tracked files are not clean")
	}
	return nil
}

func emitArtifactReceipt(output io.Writer, filename string, plan declarativerelease.Plan, componentID string, verification declarativerelease.RegistryVerification) error {
	receipt, err := declarativerelease.MaterializeArtifactReceipt(plan, componentID, verification)
	if err != nil {
		return err
	}
	encoded, err := declarativerelease.CanonicalJSON(receipt)
	if err != nil {
		return err
	}
	if err := writeExclusive(filename, append(encoded, '\n')); err != nil {
		return err
	}
	_, err = output.Write(append(encoded, '\n'))
	return err
}

func selectedRelease(plan declarativerelease.Plan, componentID string) (declarativerelease.PlanRelease, error) {
	for _, release := range plan.Releases {
		if release.ComponentID == componentID {
			return release, nil
		}
	}
	return declarativerelease.PlanRelease{}, fmt.Errorf("component %q is not in release plan", componentID)
}

func buildArguments(release declarativerelease.PlanRelease, plan declarativerelease.Plan, directory string) []string {
	return []string{
		"buildx", "build", "--platform", "linux/amd64", "--provenance=mode=min",
		"--file", release.Artifact.Dockerfile,
		"--label", "org.opencontainers.image.revision=" + plan.HeadSHA,
		"--label", "dev.fugue.release.plan=" + plan.PlanDigest,
		"--tag", release.Artifact.Repository + ":" + plan.HeadSHA,
		"--metadata-file", filepath.Join(directory, "build.json"),
		"--output", "type=oci,tar=false,dest=" + filepath.Join(directory, "image"), release.Artifact.Context,
	}
}

// Buildx wraps its actual image index (platform manifest plus provenance) in
// an OCI layout. Publish that exact child, never the transport wrapper.
func loadCandidate(directory string, plan declarativerelease.Plan, repository string) (v1.ImageIndex, string, error) {
	metadata, err := os.ReadFile(filepath.Join(directory, "build.json"))
	if err != nil || len(metadata) > 128<<10 {
		return nil, "", errors.New("build metadata is unavailable or oversized")
	}
	digest, err := topDigestFromBuildMetadata(metadata)
	if err != nil {
		return nil, "", err
	}
	root, err := layout.ImageIndexFromPath(filepath.Join(directory, "image"))
	if err != nil {
		return nil, "", err
	}
	wrapper, err := root.IndexManifest()
	if err != nil || len(wrapper.Manifests) != 1 {
		return nil, "", errors.New("expected a single OCI candidate")
	}
	desc := wrapper.Manifests[0]
	if desc.Digest.String() != digest || desc.Annotations["io.containerd.image.name"] != repository+":"+plan.HeadSHA {
		return nil, "", errors.New("candidate tag or digest differs from build")
	}
	index, err := root.ImageIndex(desc.Digest)
	if err != nil {
		return nil, "", err
	}
	actual, err := index.Digest()
	if err != nil || actual != desc.Digest {
		return nil, "", errors.New("candidate index digest mismatch")
	}
	manifest, err := index.IndexManifest()
	if err != nil {
		return nil, "", err
	}
	platforms := 0
	for _, entry := range manifest.Manifests {
		img, err := index.Image(entry.Digest)
		if err != nil {
			return nil, "", err
		}
		if err := verifyCandidateContent(img, entry.Digest); err != nil {
			return nil, "", err
		}
		if entry.Annotations["vnd.docker.reference.type"] == "attestation-manifest" {
			continue
		}
		platforms++
		if entry.Platform == nil || entry.Platform.OS != "linux" || entry.Platform.Architecture != "amd64" {
			return nil, "", errors.New("candidate platform must be linux/amd64")
		}
		cfg, err := img.ConfigFile()
		if err != nil {
			return nil, "", err
		}
		if cfg.OS != "linux" || cfg.Architecture != "amd64" || cfg.Config.Labels["org.opencontainers.image.revision"] != plan.HeadSHA ||
			cfg.Config.Labels["dev.fugue.release.plan"] != plan.PlanDigest {
			return nil, "", errors.New("candidate image differs from planned platform, source or plan")
		}
	}
	if platforms != 1 {
		return nil, "", errors.New("candidate must have one runnable platform")
	}
	return index, digest, nil
}

// A layout lookup uses digest-shaped filenames. Check the bytes themselves
// before granting the registry a tag, including BuildKit's provenance blobs.
func verifyCandidateContent(image v1.Image, expected v1.Hash) error {
	digest, err := image.Digest()
	if err != nil || digest != expected {
		return errors.New("candidate manifest digest mismatch")
	}
	manifest, err := image.Manifest()
	if err != nil {
		return err
	}
	config, err := image.RawConfigFile()
	if err != nil {
		return err
	}
	hash, size, err := v1.SHA256(bytes.NewReader(config))
	if err != nil || hash != manifest.Config.Digest || size != manifest.Config.Size {
		return errors.New("candidate config digest mismatch")
	}
	for _, desc := range manifest.Layers {
		layer, err := image.LayerByDigest(desc.Digest)
		if err != nil {
			return err
		}
		reader, err := layer.Compressed()
		if err != nil {
			return err
		}
		hash, size, err := v1.SHA256(reader)
		closeErr := reader.Close()
		if err != nil || closeErr != nil || hash != desc.Digest || size != desc.Size {
			return errors.New("candidate layer digest mismatch")
		}
	}
	return nil
}

func decodeTagPreflight(raw []byte, image string) (*declarativerelease.RegistryVerification, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, errors.New("immutable source tag preflight receipt is invalid")
	}
	if _, exists := fields["exists"]; exists {
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		var value struct {
			Exists bool   `json:"exists"`
			Image  string `json:"image"`
		}
		if err := decoder.Decode(&value); err != nil || value.Exists || value.Image != image {
			return nil, errors.New("immutable source tag preflight receipt is invalid")
		}
		return nil, nil
	}
	verification, err := declarativerelease.DecodeRegistryVerification(bytes.NewReader(raw))
	if err != nil || verification.Image == "" || verification.Verification != "registry_manifest_config_and_layer_get" ||
		verification.LayerProbeCount < 1 || verification.TotalLayerBytes < 1 {
		return nil, errors.New("existing immutable source tag lacks complete registry verification")
	}
	return &verification, nil
}

func topDigestFromBuildMetadata(raw []byte) (string, error) {
	var value map[string]any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		return "", err
	}
	digest, _ := value["containerimage.digest"].(string)
	if !strings.HasPrefix(digest, "sha256:") || len(digest) != len("sha256:")+64 {
		return "", errors.New("build metadata top digest is invalid")
	}
	for _, character := range digest[len("sha256:"):] {
		if !strings.ContainsRune("0123456789abcdef", character) {
			return "", errors.New("build metadata top digest is invalid")
		}
	}
	return digest, nil
}

func boundedExternal(ctx context.Context, input []byte, limit int, binary string, arguments ...string) ([]byte, error) {
	return boundedExternalInDirectory(ctx, "", input, limit, binary, arguments...)
}

func boundedExternalInDirectory(ctx context.Context, directory string, input []byte, limit int, binary string, arguments ...string) ([]byte, error) {
	command := exec.CommandContext(ctx, binary, arguments...)
	command.Dir = directory
	command.Stdin = bytes.NewReader(input)
	var stdout, stderr limitedBuffer
	stdout.limit = limit
	stderr.limit = 128 << 10
	command.Stdout = &stdout
	command.Stderr = &stderr
	if err := command.Run(); err != nil {
		return nil, fmt.Errorf("%s failed: %w: %s", filepath.Base(binary), err, strings.TrimSpace(stderr.String()))
	}
	if stdout.exceeded || stderr.exceeded {
		return nil, errors.New("external command output exceeded limit")
	}
	return stdout.Bytes(), nil
}
