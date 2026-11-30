package releaseguardian

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/types"
)

func TestVerifyCandidateOCIArchive(t *testing.T) {
	t.Run("amd64 default", func(t *testing.T) {
		testCandidateOCIArchive(t, "amd64", "", "", "linux/arm64")
	})
	t.Run("arm64 requires explicit platform", func(t *testing.T) {
		testCandidateOCIArchive(t, "arm64", "v8", "linux/arm64", "")
	})
}

func testCandidateOCIArchive(t *testing.T, architecture, variant, platform, otherPlatform string) {
	t.Helper()
	var expected CandidateOCIArchive
	expected.SourceRevision = strings.Repeat("a", 40)
	expected.Platform = platform
	marshal := func(value any) []byte {
		t.Helper()
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	descriptor := func(media types.MediaType, raw []byte) v1.Descriptor {
		hash, err := v1.NewHash(digest(raw))
		if err != nil {
			t.Fatal(err)
		}
		return v1.Descriptor{MediaType: media, Size: int64(len(raw)), Digest: hash}
	}
	config := marshal(v1.ConfigFile{OS: "linux", Architecture: architecture, Variant: variant,
		Config: v1.Config{Labels: map[string]string{"org.opencontainers.image.revision": expected.SourceRevision}}})
	layer := []byte("test layer bytes")
	layerDesc := descriptor(types.OCILayer, layer)
	configDesc := descriptor(types.OCIConfigJSON, config)
	manifest := marshal(v1.Manifest{SchemaVersion: 2, MediaType: types.OCIManifestSchema1,
		Config: configDesc, Layers: []v1.Descriptor{layerDesc}})
	member := descriptor(types.OCIManifestSchema1, manifest)
	member.Platform = &v1.Platform{OS: "linux", Architecture: architecture, Variant: variant}
	index := marshal(v1.IndexManifest{SchemaVersion: 2, MediaType: types.OCIImageIndex, Manifests: []v1.Descriptor{member}})
	expected.ManifestDigest = member.Digest.String()
	expected.ConfigDigest = configDesc.Digest.String()
	type entry struct {
		name string
		data []byte
	}
	blobs := []entry{
		{"index.json", index}, {"oci-layout", []byte(`{"imageLayoutVersion":"1.0.0"}`)},
		{ociBlobPath(expected.ManifestDigest), manifest}, {ociBlobPath(expected.ConfigDigest), config},
		{ociBlobPath(layerDesc.Digest.String()), layer},
	}
	pack := func(entries []entry) []byte {
		t.Helper()
		var output bytes.Buffer
		writer := tar.NewWriter(&output)
		for _, entry := range entries {
			if err := writer.WriteHeader(&tar.Header{Name: entry.name, Mode: 0600, Size: int64(len(entry.data))}); err != nil {
				t.Fatal(err)
			}
			if _, err := writer.Write(entry.data); err != nil {
				t.Fatal(err)
			}
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		return output.Bytes()
	}
	archive := pack(blobs)
	expected.ArchiveDigest = digest(archive)
	verified, err := VerifyCandidateOCIArchive(t.Context(), bytes.NewReader(archive), expected)
	if err != nil || verified.Platform != "linux/"+architecture || verified.VerifiedLayers != 1 {
		t.Fatalf("candidate did not verify: %+v %v", verified, err)
	}
	for _, rejectedPlatform := range []string{otherPlatform, "linux/arm"} {
		pins := expected
		pins.Platform = rejectedPlatform
		if _, err := VerifyCandidateOCIArchive(t.Context(), bytes.NewReader(archive), pins); err == nil {
			t.Errorf("unexpectedly verified candidate as platform %q", rejectedPlatform)
		}
	}
	corruptLayer := append(append([]entry{}, blobs[:4]...), entry{blobs[4].name, []byte("bad layer bytes!")})
	opaq := []byte("unreferenced")
	for _, test := range []struct {
		name    string
		raw     []byte
		rev     string
		archive string
	}{
		{"unreviewed revision", archive, strings.Repeat("b", 40), expected.ArchiveDigest},
		{"wrong outer pin", archive, expected.SourceRevision, digest([]byte("other tar"))},
		{"missing layer", pack(blobs[:4]), expected.SourceRevision, ""},
		{"modified layer", pack(corruptLayer), expected.SourceRevision, ""},
		{"duplicated layer", pack(append(append([]entry{}, blobs...), blobs[4])), expected.SourceRevision, ""},
		{"extra blob", pack(append(append([]entry{}, blobs...), entry{ociBlobPath(digest(opaq)), opaq})), expected.SourceRevision, ""},
		{"trailing data", append(bytes.Clone(archive), byte(1)), expected.SourceRevision, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			pins := expected
			pins.SourceRevision, pins.ArchiveDigest = test.rev, test.archive
			if pins.ArchiveDigest == "" {
				pins.ArchiveDigest = digest(test.raw)
			}
			if _, err := VerifyCandidateOCIArchive(t.Context(), bytes.NewReader(test.raw), pins); err == nil {
				t.Fatal("unexpectedly verified candidate")
			}
		})
	}
}
