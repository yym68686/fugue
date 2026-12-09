//go:build linux

package nodefile

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"fugue/internal/testkit"
	"golang.org/x/sys/unix"
)

func TestReadMountExecutorListsPinnedChildren(t *testing.T) {
	dir, outside := t.TempDir(), t.TempDir()
	for _, dirName := range []string{"private", "z-folder"} {
		testkit.NoErr(t, os.Mkdir(filepath.Join(dir, dirName), 0750))
	}
	testkit.NoErr(t, os.WriteFile(filepath.Join(dir, "a-file"), []byte("abc"), 0640))
	testkit.NoErr(t, os.WriteFile(filepath.Join(outside, "not-for-export"), []byte("not for export"), 0600))
	testkit.NoErr(t, os.Link(filepath.Join(outside, "not-for-export"), filepath.Join(dir, "hardlink")))
	testkit.NoErr(t, os.Symlink(outside, filepath.Join(dir, "link")))
	testkit.NoErr(t, unix.Mkfifo(filepath.Join(dir, "wait"), 0600))
	target := Target{TenantID: "tenant", AppID: "app", Node: "node", Namespace: "ns", PodUID: "pod", ContainerID: "instance", ContainerName: "app"}
	executor := ReadMountExecutor{
		ReservedTopDirs: []string{"private"},
		Resolver: readMountFunc(func(_ context.Context, got Target, mount string) (*os.File, error) {
			if got != target || mount != "data" {
				return nil, ErrUnauthorized
			}
			return os.Open(dir)
		}),
	}
	now := time.Now()
	bound := Binding{Target: target, MountID: "data", IssuedAt: now, ExpiresAt: now.Add(10 * time.Second), Request: Request{Operation: List, Path: "."}}
	raw, err := executor.ExecuteFile(t.Context(), bound, nil)
	testkit.NoErr(t, err)
	var entries []DirectoryEntry
	if err := json.Unmarshal(raw, &entries); err != nil || len(entries) != 3 {
		t.Fatalf("expected three visible children, got %q: %v", raw, err)
	}
	testkit.Requiref(t, !(entries[0].Name != "z-folder" || entries[0].Kind != "dir" ||
		entries[1].Path != "a-file" || entries[1].Kind != "file" || entries[1].Size != 3 || entries[1].Mode != 0640 ||
		entries[2].Name != "link" || entries[2].Kind != "symlink"), "wrong entries: %+v", entries)
	for _, rel := range []string{"link", "private", "a-file", "../outside"} {
		b := bound
		b.Request.Path = rel
		if _, err := executor.ExecuteFile(t.Context(), b, nil); err == nil {
			t.Fatalf("unexpected listing of %s", rel)
		}
	}
	bound.Request.Options.Depth = 2
	if raw, err := executor.ExecuteFile(t.Context(), bound, nil); len(raw) != 0 || !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("unsupported depth returned a successful partial listing: %q %v", raw, err)
	}
}

type readMountFunc func(context.Context, Target, string) (*os.File, error)

func (f readMountFunc) OpenReadMount(ctx context.Context, t Target, mount string) (*os.File, error) {
	return f(ctx, t, mount)
}

func TestReadMountExecutorConfinesFilesAndIdentity(t *testing.T) {
	dir, outside := t.TempDir(), t.TempDir()
	target := Target{TenantID: "tenant", AppID: "app", Node: "node", Namespace: "ns", PodUID: "pod", ContainerID: "instance", ContainerName: "app"}
	testkit.NoErr(t, os.WriteFile(filepath.Join(dir, "regular"), []byte("abcdef"), 0600))
	testkit.NoErr(t, os.Symlink(outside, filepath.Join(dir, "link")))
	testkit.NoErr(t, unix.Mkfifo(filepath.Join(dir, "fifo"), 0600))
	opened := 0
	e := ReadMountExecutor{
		ReservedTopDirs: []string{"internal"},
		Resolver: readMountFunc(func(_ context.Context, got Target, mount string) (*os.File, error) {
			if got != target || mount != "data" {
				return nil, ErrUnauthorized
			}
			opened++
			return os.Open(dir)
		}),
	}
	now := time.Now()
	bound := Binding{Target: target, MountID: "data", IssuedAt: now, ExpiresAt: now.Add(10 * time.Second), Request: Request{Operation: Read, Path: "regular", Options: Options{ReadMaxBytes: 3}}}
	got, err := e.ExecuteFile(t.Context(), bound, nil)
	testkit.NoErrf(t, err, "expected bounded read, got %q: %v", got, err)
	receipt, err := DecodeReadReceipt(got, 3)
	testkit.Requiref(t, !(err != nil || string(receipt.Content) != "abc" || receipt.Size != 6 ||
		receipt.Mode != 0600 || !receipt.Truncated || receipt.ModifiedAt.IsZero()), "expected metadata from the same file, got %+v: %v", receipt, err)
	for _, limit := range []int{0, 2, 4, MaxWriteBytes + 1} {
		if _, err := DecodeReadReceipt(got, limit); !errors.Is(err, ErrNodeFileUnavailable) {
			t.Fatalf("accepted the receipt as a different read limit %d: %v", limit, err)
		}
	}
	for _, path := range []string{"link/outside", "fifo", "internal/file", "../outside", "."} {
		b := bound
		b.Request.Path = path
		if _, err := e.ExecuteFile(t.Context(), b, nil); err == nil {
			t.Fatalf("unexpected success for %s", path)
		}
	}
	testkit.Require(t, opened == 3, "syntactically denied paths must not reach the runtime resolver")
	testkit.NoErr(t, os.Link(filepath.Join(dir, "regular"), filepath.Join(outside, "alias")))
	if got, err := e.ExecuteFile(t.Context(), bound, nil); len(got) != 0 || !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("hard-linked inode was not rejected: %q %v", got, err)
	}
	testkit.NoErr(t, os.Remove(filepath.Join(outside, "alias")))
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := e.ExecuteFile(cancelled, bound, nil); !errors.Is(err, ErrUnauthorized) {
		t.Fatal("cancelled input did not fail closed", err)
	}
	expired := bound
	expired.ExpiresAt = now.Add(-time.Second)
	if _, err := e.ExecuteFile(t.Context(), expired, nil); !errors.Is(err, ErrUnauthorized) {
		t.Fatal("expired authorization did not fail closed", err)
	}
	replaced := bound
	replaced.Target.ContainerID = "replacement"
	if _, err := e.ExecuteFile(t.Context(), replaced, nil); !errors.Is(err, ErrUnauthorized) {
		t.Fatal("unrecognized container incarnation did not fail closed", err)
	}
}
