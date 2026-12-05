//go:build linux

package nodefile

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

type readMountFunc func(context.Context, Target, string) (*os.File, error)

func (f readMountFunc) OpenReadMount(ctx context.Context, t Target, mount string) (*os.File, error) {
	return f(ctx, t, mount)
}

func TestReadMountExecutorConfinesFilesAndIdentity(t *testing.T) {
	dir, outside := t.TempDir(), t.TempDir()
	target := Target{TenantID: "tenant", AppID: "app", Node: "node", Namespace: "ns", PodUID: "pod", ContainerID: "instance", ContainerName: "app"}
	if err := os.WriteFile(filepath.Join(dir, "regular"), []byte("abcdef"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mkfifo(filepath.Join(dir, "fifo"), 0600); err != nil {
		t.Fatal(err)
	}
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
	if err != nil || string(got) != "abc" {
		t.Fatalf("expected bounded read, got %q: %v", got, err)
	}
	for _, path := range []string{"link/outside", "fifo", "internal/file", "../outside", "."} {
		b := bound
		b.Request.Path = path
		if _, err := e.ExecuteFile(t.Context(), b, nil); err == nil {
			t.Fatalf("unexpected success for %s", path)
		}
	}
	if opened != 3 {
		t.Fatal("syntactically denied paths must not reach the runtime resolver")
	}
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
