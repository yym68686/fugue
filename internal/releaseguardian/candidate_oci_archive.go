package releaseguardian

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/types"
)

const maxCandidateArchiveBytes = maxNativeImageBytes + 4*maxNativeManifestBytes

type CandidateOCIArchive struct {
	SourceRevision string `json:"sourceRevision"`
	ManifestDigest string `json:"manifestDigest"`
	ConfigDigest   string `json:"configDigest"`
	ArchiveDigest  string `json:"archiveDigest"`
	VerifiedLayers int    `json:"verifiedLayers"`
	Platform       string `json:"platform"`
}

// VerifyCandidateOCIArchive verifies a single-platform build export using local
// bytes. The independent release verifier still needs runtime registry readback.
func VerifyCandidateOCIArchive(ctx context.Context, archive io.Reader, expected CandidateOCIArchive) (CandidateOCIArchive, error) {
	if archive == nil || !shaPattern.MatchString(expected.SourceRevision) ||
		!digestPattern.MatchString(expected.ManifestDigest) || !digestPattern.MatchString(expected.ConfigDigest) ||
		!digestPattern.MatchString(expected.ArchiveDigest) {
		return CandidateOCIArchive{}, errors.New("candidate archive requires source, archive, manifest and config pins")
	}
	if expected.Platform == "" {
		expected.Platform = "linux/amd64"
	}
	if expected.Platform != "linux/amd64" && expected.Platform != "linux/arm64" {
		return CandidateOCIArchive{}, errors.New("candidate archive requires platform linux/amd64 or linux/arm64")
	}
	architecture := strings.TrimPrefix(expected.Platform, "linux/")
	hash := sha256.New()
	bound := &io.LimitedReader{R: archive, N: maxCandidateArchiveBytes + 1}
	raw := io.TeeReader(bound, hash)
	files := tar.NewReader(raw)
	metadata := make(map[string][]byte, 4)
	blobs := make(map[string]int64)
	dirs := make(map[string]bool, 2)
	manifestPath := ociBlobPath(expected.ManifestDigest)
	configPath := ociBlobPath(expected.ConfigDigest)
	for {
		if err := ctx.Err(); err != nil {
			return CandidateOCIArchive{}, err
		}
		entry, err := files.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return CandidateOCIArchive{}, fmt.Errorf("read candidate archive: %w", err)
		}
		if entry.Typeflag == tar.TypeDir && (entry.Name == "blobs/" || entry.Name == "blobs/sha256/") &&
			entry.Size == 0 && !dirs[entry.Name] {
			dirs[entry.Name] = true
			continue
		}
		if entry.Typeflag != tar.TypeReg || entry.Size <= 0 || entry.Size > maxNativeImageBytes {
			return CandidateOCIArchive{}, errors.New("candidate archive contains a non-regular or oversized file")
		}
		switch entry.Name {
		case "index.json", "oci-layout", manifestPath, configPath:
			maxSize := int64(maxNativeManifestBytes)
			if entry.Name == configPath {
				maxSize = maxNativeConfigBytes
			}
			if entry.Size > maxSize || metadata[entry.Name] != nil {
				return CandidateOCIArchive{}, errors.New("candidate archive contains duplicate or oversized metadata")
			}
			content, err := io.ReadAll(files)
			if err != nil {
				return CandidateOCIArchive{}, fmt.Errorf("read candidate OCI metadata: %w", err)
			}
			metadata[entry.Name] = content
		default:
			suffix, ok := strings.CutPrefix(entry.Name, "blobs/sha256/")
			pin := "sha256:" + suffix
			if !ok || !digestPattern.MatchString(pin) || len(blobs) == 512 || blobs[pin] != 0 {
				return CandidateOCIArchive{}, errors.New("candidate archive contains an unexpected or duplicate OCI object")
			}
			blobHash := sha256.New()
			size, err := io.Copy(blobHash, files)
			if err != nil || size != entry.Size || fmt.Sprintf("sha256:%x", blobHash.Sum(nil)) != pin {
				return CandidateOCIArchive{}, errors.New("candidate archive layer did not match its digest or size")
			}
			blobs[pin] = size
		}
	}
	// A normal OCI tar can be padded with zero bytes after the end markers.
	// Refuse appended entries even when the separately retained archive digest matches.
	tail, err := io.ReadAll(io.LimitReader(raw, 1<<20))
	if err != nil || len(tail) == 1<<20 || len(bytes.Trim(tail, "\x00")) != 0 ||
		bound.N <= 0 || fmt.Sprintf("sha256:%x", hash.Sum(nil)) != expected.ArchiveDigest {
		return CandidateOCIArchive{}, errors.New("candidate archive digest, size or end padding did not match")
	}
	var layout struct {
		ImageLayoutVersion string `json:"imageLayoutVersion"`
	}
	var index v1.IndexManifest
	if json.Unmarshal(metadata["oci-layout"], &layout) != nil || layout.ImageLayoutVersion != "1.0.0" ||
		json.Unmarshal(metadata["index.json"], &index) != nil || index.SchemaVersion != 2 ||
		index.MediaType != types.OCIImageIndex || len(index.Manifests) != 1 {
		return CandidateOCIArchive{}, errors.New("candidate archive lacks a single OCI image layout")
	}
	member := index.Manifests[0]
	manifestBytes := metadata[manifestPath]
	if member.MediaType != types.OCIManifestSchema1 || len(member.URLs) != 0 ||
		member.Digest.String() != expected.ManifestDigest || member.Size != int64(len(manifestBytes)) ||
		digest(manifestBytes) != expected.ManifestDigest || member.Platform == nil ||
		member.Platform.OS != "linux" || member.Platform.Architecture != architecture ||
		!validNativeOCIVariant(architecture, member.Platform.Variant) || member.Platform.OSVersion != "" {
		return CandidateOCIArchive{}, fmt.Errorf("candidate archive index did not match the pinned %s manifest", expected.Platform)
	}
	var manifest v1.Manifest
	configBytes := metadata[configPath]
	if json.Unmarshal(manifestBytes, &manifest) != nil || manifest.SchemaVersion != 2 ||
		manifest.MediaType != types.OCIManifestSchema1 || manifest.Config.MediaType != types.OCIConfigJSON ||
		manifest.Config.Digest.String() != expected.ConfigDigest || manifest.Config.Size != int64(len(configBytes)) ||
		len(manifest.Config.URLs) != 0 || digest(configBytes) != expected.ConfigDigest ||
		!matchesNativeOCIConfigArchitecture(configBytes, expected.SourceRevision, architecture) ||
		len(manifest.Layers) == 0 || len(manifest.Layers) > 512 {
		return CandidateOCIArchive{}, errors.New("candidate archive manifest or image configuration did not match the reviewed candidate")
	}
	seen := make(map[string]bool, len(manifest.Layers))
	for _, layer := range manifest.Layers {
		pin := layer.Digest.String()
		if !layer.MediaType.IsLayer() || !layer.MediaType.IsDistributable() || len(layer.URLs) != 0 ||
			layer.Size <= 0 || blobs[pin] != layer.Size {
			return CandidateOCIArchive{}, errors.New("candidate archive does not contain an exact, local OCI layer")
		}
		seen[pin] = true
	}
	if len(seen) != len(blobs) {
		return CandidateOCIArchive{}, errors.New("candidate archive contains unreferenced OCI blobs")
	}
	expected.VerifiedLayers = len(seen)
	return expected, nil
}

func ociBlobPath(pin string) string {
	return "blobs/sha256/" + strings.TrimPrefix(pin, "sha256:")
}
