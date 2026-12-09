package store

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
)

func TestCompilerInputBlockProfilesPreserveExactStream(t *testing.T) {
	raw := []byte(`{"nested":[` + strings.Repeat(`{"literal":"中文\\\"}],[","facts":[{"a":42}]},`, 6000) + `{}]}`)
	for _, minimum := range []int{256, 2048, 4096, 8192} {
		for _, bits := range []int{0, 3, 4} {
			t.Run(fmt.Sprintf("%d/%d", minimum, bits), func(t *testing.T) {
				s := sharedSplitter{minimum: minimum, boundaryBits: bits}
				var restored []byte
				for offset := 0; offset < len(raw); offset += inputChunkBytes {
					if err := s.blocks(raw[offset:min(offset+inputChunkBytes, len(raw))], func(block []byte) error {
						testkit.Require(t, !(len(block) < 1 || len(block) > sharedBlockMax), "unbounded block")
						restored = append(restored, block...)
						return nil
					}); err != nil {
						t.Fatal(err)
					}
				}
				testkit.Require(t, bytes.Equal(raw, restored), "profile changed bytes")
			})
		}
	}
}

func TestCompilerInputAnchoredBlocksPostgresOldReader(t *testing.T) {
	s := separatedTestStore(t)
	updateStoragePolicy(t, s, func(settings *storagePolicySnapshot) {
		settings.Blocks = compilerInputBlockPolicy{Version: 1, MinimumBytes: 256, BoundaryBits: 4}
	})
	snapshot := separatedFixture(t)
	digest, err := platformconfig.RuntimeSnapshotDigest(snapshot)
	mustNoErr(t, err)
	testkit.NoErr(t, s.EnsurePlatformCompilerInput(snapshot, digest))
	reader := &Store{db: s.db, databaseURL: s.databaseURL, dbReady: true}
	assertSeparatedEquivalent(t, reader, snapshot, digest)
}
