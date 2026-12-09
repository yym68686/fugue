package snapshotnative

import (
	"bytes"
	"fmt"
	"fugue/internal/testkit"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/longhorn/sparse-tools/sparse"
)

type progress struct{}

func (progress) UpdateFileHandlingProgress(int, bool, error) {}

// Run on Linux/ext4 CI using actual upstream FoldFile, not a Python imitation.
// Verify overlap overwrite, parent-only data, sparse growth and child replace.
func TestPinnedNativeFoldRetainsDataWithinWholeChildBudget(t *testing.T) {
	dir := t.TempDir()
	var filesystem syscall.Statfs_t
	if err := syscall.Statfs(dir, &filesystem); err != nil || filesystem.Type != 0xef53 {
		t.Fatalf("native budget test requires ext4: type=%x error=%v", filesystem.Type, err)
	}
	parent, child := filepath.Join(dir, "parent"), filepath.Join(dir, "child")
	const block, size = 4096, 16 << 20
	create := func(name string, writes map[int64]byte) {
		t.Helper()
		f, err := os.Create(name)
		testkit.Require(t, err == nil, err)
		defer f.Close()
		testkit.NoErr(t, f.Truncate(size))
		for offset, value := range writes {
			testkit.NoErr(t, testkit.Err(f.WriteAt(bytes.Repeat([]byte{value}, block), offset)))
		}
		testkit.NoErr(t, f.Sync())
	}
	allocated := func(name string) int64 {
		t.Helper()
		info, err := os.Stat(name)
		testkit.Require(t, err == nil, err)
		return info.Sys().(*syscall.Stat_t).Blocks * 512
	}
	create(parent, map[int64]byte{0: 1, block * 2: 2})
	create(child, map[int64]byte{block * 2: 3, block * 4: 4})
	before, bound := allocated(parent), allocated(child)
	testkit.NoErr(t, sparse.FoldFile(child, parent, progress{}))
	if growth := allocated(parent) - before; growth > bound+1<<20 {
		t.Fatalf("allocation growth %d exceeded whole-child budget %d", growth, bound)
	}
	testkit.NoErr(t, os.Remove(child))
	testkit.NoErr(t, os.Link(parent, child))
	testkit.NoErr(t, os.Remove(parent))
	f, err := os.Open(child)
	testkit.Require(t, err == nil, err)
	defer f.Close()
	for offset, value := range map[int64]byte{0: 1, block: 0, block * 2: 3, block * 4: 4, size - block: 0} {
		got := make([]byte, block)
		testkit.NoErr(t, testkit.Err(f.ReadAt(got, offset)))
		testkit.Requiref(t, bytes.Equal(got, bytes.Repeat([]byte{value}, block)), "retained view changed at %d", offset)
	}
}

// Exercise rolling topology changes, including zero overwrites, using the
// actual four-worker fold implementation. A protected ancestor is never folded.
func TestFifteenNativeFoldsPreserveProtectedAndNewestViews(t *testing.T) {
	dir := t.TempDir()
	const block, blocks = 4096, 64
	type layer struct {
		path string
		data map[int]byte
	}
	layers := make([]layer, 17)
	expected := make([]byte, blocks)
	for i := range layers {
		layers[i] = layer{filepath.Join(dir, fmt.Sprint(i)), map[int]byte{}}
		if i == 0 {
			for offset := 0; offset < blocks; offset++ {
				layers[i].data[offset] = 1
			}
		} else {
			layers[i].data[(i*3)%blocks] = byte(i)
			layers[i].data[(i*7)%blocks] = 0
		}
		f, err := os.Create(layers[i].path)
		testkit.Require(t, err == nil, err)
		testkit.NoErr(t, f.Truncate(block*blocks))
		for offset, value := range layers[i].data {
			testkit.NoErr(t, testkit.Err(f.WriteAt(bytes.Repeat([]byte{value}, block), int64(offset*block))))
			expected[offset] = value
		}
		testkit.NoErr(t, f.Sync())
		f.Close()
	}
	protected, err := os.ReadFile(layers[0].path)
	testkit.Require(t, err == nil, err)
	for len(layers) > 2 {
		// Re-evaluate cost after every topology change, not a cached ordering.
		selected, cost := 1, blocks+1
		for i := 1; i < len(layers)-1; i++ {
			if len(layers[i+1].data) < cost {
				selected, cost = i, len(layers[i+1].data)
			}
		}
		parent, child := layers[selected], layers[selected+1]
		testkit.NoErr(t, sparse.FoldFile(child.path, parent.path, progress{}))
		testkit.NoErr(t, os.Remove(child.path))
		testkit.NoErr(t, os.Link(parent.path, child.path))
		testkit.NoErr(t, os.Remove(parent.path))
		merged := map[int]byte{}
		for offset, value := range parent.data {
			merged[offset] = value
		}
		for offset, value := range child.data {
			merged[offset] = value
		}
		layers[selected+1].data = merged
		layers = append(layers[:selected], layers[selected+1:]...)
	}
	current, err := os.ReadFile(layers[0].path)
	testkit.Requiref(t, !(err != nil || !bytes.Equal(current, protected)), "protected snapshot changed: %v", err)
	newest, err := os.ReadFile(layers[1].path)
	testkit.Require(t, err == nil, err)
	for offset, value := range expected {
		view := protected[offset*block : (offset+1)*block]
		if _, present := layers[1].data[offset]; present {
			view = newest[offset*block : (offset+1)*block]
		}
		testkit.Requiref(t, bytes.Equal(view, bytes.Repeat([]byte{value}, block)), "newest view changed at block %d", offset)
	}
}
