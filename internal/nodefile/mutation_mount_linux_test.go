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

type mutationMountFunc func(context.Context, Target, string) (*os.File, *os.File, error)

func (f mutationMountFunc) OpenMutationMount(ctx context.Context, t Target, mount string) (*os.File, *os.File, error) {
	return f(ctx, t, mount)
}

func mutationMountFixture(t *testing.T) (MutationMountExecutor, Binding, string, string) {
	t.Helper()
	base := t.TempDir()
	root, stage := filepath.Join(base, "workspace"), filepath.Join(base, "private-stage")
	for _, name := range []string{root, stage} {
		testkit.NoErr(t, os.Mkdir(name, 0700))
	}
	target := Target{TenantID: "tenant", AppID: "app", Node: "node", Namespace: "ns", PodUID: "pod", ContainerID: "instance", ContainerName: "app"}
	executor := MutationMountExecutor{
		ReservedTopDirs: []string{"reserved"},
		Resolver: mutationMountFunc(func(_ context.Context, got Target, mount string) (*os.File, *os.File, error) {
			if target != got || mount != "volume" {
				return nil, nil, ErrUnauthorized
			}
			r, err := os.Open(root)
			if err != nil {
				return nil, nil, err
			}
			s, err := os.Open(stage)
			return r, s, err
		}),
	}
	now := time.Now()
	return executor, Binding{Target: target, MountID: "volume", IssuedAt: now, ExpiresAt: now.Add(20 * time.Second)}, root, stage
}

func TestMutationMountAtomicWriteAndTypedReceipt(t *testing.T) {
	e, b, root, stage := mutationMountFixture(t)
	payload := []byte("new data")
	spec, err := DescribeWrite(payload, 0640, true)
	testkit.NoErr(t, err)
	b.Request = Request{Operation: Write, Path: "one/two/data", Options: Options{Write: spec}}
	raw, err := e.ExecuteFile(t.Context(), b, payload)
	testkit.NoErr(t, err)
	var receipt mutationMountReceipt
	if err := json.Unmarshal(raw, &receipt); err != nil || receipt.Operation != Write || receipt.Path != b.Request.Path ||
		receipt.Size != int64(len(payload)) || receipt.Mode != 0640 || receipt.Modified.IsZero() {
		t.Fatalf("unexpected write receipt: %s %v", raw, err)
	}
	file := filepath.Join(root, b.Request.Path)
	old, err := os.Open(file)
	testkit.NoErr(t, err)
	defer old.Close()
	newPayload := []byte{}
	b.Request.Options.Write, _ = DescribeWrite(newPayload, 0600, false)
	if _, err := e.ExecuteFile(t.Context(), b, newPayload); err != nil {
		t.Fatal(err)
	}
	before, err := old.Stat()
	testkit.NoErr(t, err)
	after, err := os.Stat(file)
	testkit.Requiref(t, !(err != nil || os.SameFile(before, after) || before.Size() != int64(len(payload)) || after.Size() != 0 || after.Mode().Perm() != 0600), "write was not a whole-file replacement: %v %v %v", before, after, err)
	entries, err := os.ReadDir(stage)
	testkit.Requiref(t, !(err != nil || len(entries) != 0), "staging not cleaned: %v %v", entries, err)
}

func TestMutationMountRefusesTraversalAliasedWritesAndStaleTargets(t *testing.T) {
	e, b, root, stage := mutationMountFixture(t)
	outside := filepath.Join(stage, "sentinel")
	testkit.NoErr(t, os.WriteFile(outside, []byte("keep"), 0600))
	for _, link := range []struct{ to, name string }{{stage, "symlink-parent"}, {outside, "symlink-leaf"}} {
		testkit.NoErr(t, os.Symlink(link.to, filepath.Join(root, link.name)))
	}
	testkit.NoErr(t, os.Link(outside, filepath.Join(root, "hardlink")))
	testkit.NoErr(t, unix.Mkfifo(filepath.Join(root, "fifo"), 0600))
	payload := []byte("wrong")
	spec, _ := DescribeWrite(payload, 0600, true)
	for _, name := range []string{"symlink-parent/sentinel", "symlink-parent/new/x", "symlink-leaf", "hardlink", "fifo", "../private-stage/sentinel", "reserved/file", "."} {
		b.Request = Request{Operation: Write, Path: name, Options: Options{Write: spec}}
		if got, err := e.ExecuteFile(t.Context(), b, payload); err == nil || got != nil {
			t.Fatalf("unsafe write for %q: %q %v", name, got, err)
		}
	}
	b.Request.Path = "authorized-entry"
	for _, change := range []func(*Binding){
		func(b *Binding) { b.Target.ContainerID = "replaced" },
		func(b *Binding) { b.ExpiresAt = b.IssuedAt.Add(-time.Second) },
		func(b *Binding) { b.Request.Options.Write.Mode = 0600 | 04000 },
	} {
		bad := b
		change(&bad)
		if _, err := e.ExecuteFile(t.Context(), bad, payload); !errors.Is(err, ErrUnauthorized) {
			t.Fatalf("unbound operation was not denied: %v", err)
		}
	}
	if _, err := e.ExecuteFile(t.Context(), b, []byte("other")); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("substituted payload was not denied: %v", err)
	}
	got, err := os.ReadFile(outside)
	testkit.Require(t, !(err != nil || string(got) != "keep"), "a non-workspace inode changed", string(got), err)
}

func TestMutationMountMkdirAndNonrecursiveRemove(t *testing.T) {
	e, b, root, stage := mutationMountFixture(t)
	b.Request = Request{Operation: Mkdir, Path: "one/two", Options: Options{Mode: 0750, Parents: true}}
	if _, err := e.ExecuteFile(t.Context(), b, nil); err != nil {
		t.Fatal(err)
	}
	b.Request.Options.Mode = 0777
	if _, err := e.ExecuteFile(t.Context(), b, nil); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(filepath.Join(root, "one/two"))
	testkit.Require(t, !(err != nil || info.Mode().Perm() != 0750), "existing directory was modified", info, err)
	testkit.NoErr(t, os.Symlink(stage, filepath.Join(root, "one/two/final-link")))
	for _, recursive := range []bool{false, true} {
		b.Request = Request{Operation: Remove, Path: "one/two", Options: Options{Recursive: recursive}}
		if _, err := e.ExecuteFile(t.Context(), b, nil); err == nil {
			t.Fatal("nonempty directory removed", recursive)
		}
	}
	for _, name := range []string{"one/two/final-link", "one/two", "one"} {
		b.Request = Request{Operation: Remove, Path: name}
		if _, err := e.ExecuteFile(t.Context(), b, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := os.Stat(stage); err != nil {
		t.Fatal("symlink target was removed", err)
	}
}
