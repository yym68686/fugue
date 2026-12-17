package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Run the actual two-way bootstrap with an isolated root. The tiny executable
// echoes each request to distinguish helper reuse from response caching.
func workspaceHelper(version string) *kubeIsolatedFilesystemExecutor {
	helper := []byte("#!/bin/sh\nset -eu\nIFS= read -r request\n" +
		"printf '{\"ok\":true,\"content_len\":%s}\\n%s' \"$((" + strconv.Itoa(len(version)) + " + ${#request}))\" \"" + version + "$request\"\n")
	return &kubeIsolatedFilesystemExecutor{helper: helper, digest: fmt.Sprintf("%x", sha256.Sum256(helper))}
}

func runWorkspaceBootstrap(root string, e *kubeIsolatedFilesystemExecutor, request string) error {
	script := strings.NewReplacer("/.fugue-fs", root+"/.fugue-fs", "/proc/self/mountinfo", root+"/mountinfo").Replace(isolatedFilesystemBootstrap)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	resp, body, err := e.runHelperStream(ctx, "fixture", false, []byte(request+"\n"), nil, func(ctx context.Context, in io.Reader, out, stderr io.Writer) error {
		cmd := exec.CommandContext(ctx, "sh", "-c", script, "fixture", strconv.Itoa(len(e.helper)), e.digest)
		cmd.Stdin, cmd.Stdout, cmd.Stderr = in, out, stderr
		return cmd.Run()
	})
	if err != nil {
		return err
	}
	if !resp.OK || string(body) != request[:1]+request {
		return fmt.Errorf("unexpected response %q for %q", body, request)
	}
	return nil
}

func TestFilesystemHelperPrivateSnapshot(t *testing.T) {
	root := t.TempDir()
	slot := filepath.Join(root, ".fugue-fs-helper-v1")
	table := filepath.Join(root, "mountinfo")
	mustNoErr(t, os.WriteFile(table, []byte("1 2 3 / /tmp rw - tmpfs tmpfs rw\n"), 0600))
	e := workspaceHelper("A")
	mustNoErr(t, runWorkspaceBootstrap(root, e, "A-cold"))
	mustNoErr(t, runWorkspaceBootstrap(root, e, "A-changed"))
	if e.sent.Load() != 1 || e.reused.Load() != 1 || e.bytes.Load() != uint64(len(e.helper)) {
		t.Fatal("warm read uploaded another program or skipped validation")
	}
	for _, bad := range [][]byte{[]byte("broken"), append(bytes.Clone(e.helper), 'x')} {
		mustNoErr(t, os.Remove(slot))
		mustNoErr(t, os.WriteFile(slot, bad, 0600))
		mustNoErr(t, runWorkspaceBootstrap(root, e, "A-restore"))
	}
	if e.sent.Load() != 3 {
		t.Fatal("corrupt or oversized cached programs must be replaced")
	}
	b := workspaceHelper("B")
	mustNoErr(t, runWorkspaceBootstrap(root, b, "B-next"))
	mustNoErr(t, runWorkspaceBootstrap(root, e, "A-rollback"))
	if e.sent.Load() != 4 || b.sent.Load() != 1 {
		t.Fatal("both version transitions need their own program")
	}
	var output bytes.Buffer
	e.writeTransferMetrics(&output)
	if !strings.Contains(output.String(), "fugue_filesystem_helper_uploads_total 4.000000\n") || strings.Contains(output.String(), "A-restore") {
		t.Fatalf("unexpected metrics %s", output.String())
	}
	mustNoErr(t, os.Remove(slot))
	target := filepath.Join(root, "tenant")
	mustNoErr(t, os.WriteFile(target, []byte("unchanged"), 0600))
	mustNoErr(t, os.Symlink(target, slot))
	mustNoErr(t, runWorkspaceBootstrap(root, e, "A-symlink"))
	if _, err := os.Readlink(slot); err != nil {
		t.Fatal(err)
	}
	mustNoErr(t, os.Remove(slot))
	mustNoErr(t, os.Rename(target, slot))
	mustNoErr(t, os.WriteFile(table, []byte("1 2 3 / "+slot+" rw - tmpfs tmpfs rw\n"), 0600))
	mustNoErr(t, runWorkspaceBootstrap(root, e, "A-mounted"))
	mustNoErr(t, os.Remove(table))
	mustNoErr(t, runWorkspaceBootstrap(root, e, "A-unknown"))
	got, err := os.ReadFile(slot)
	mustNoErr(t, err)
	if string(got) != "unchanged" || e.sent.Load() != 7 {
		t.Fatal("an untrusted slot must bypass reuse and publication")
	}
}

func TestFilesystemHelperConcurrentRevisions(t *testing.T) {
	root := t.TempDir()
	mustNoErr(t, os.WriteFile(filepath.Join(root, "mountinfo"), nil, 0600))
	errs := make(chan error, 4)
	for i := 0; i < cap(errs); i++ {
		version := []string{"A", "B"}[i%2]
		go func() { errs <- runWorkspaceBootstrap(root, workspaceHelper(version), version+"-request") }()
	}
	for range cap(errs) {
		mustNoErr(t, <-errs)
	}
	entries, err := os.ReadDir(root)
	mustNoErr(t, err)
	if len(entries) != 2 || entries[0].Name() != ".fugue-fs-helper-v1" {
		t.Fatalf("unexpected temporary state %v", entries)
	}
}

func TestFilesystemHelperRejectsSecondFetchAndPreservesUnknownMutation(t *testing.T) {
	for _, marker := range []string{filesystemHelperFetchMarker, filesystemHelperReadyMarker} {
		e := workspaceHelper("A")
		var delivered []byte
		calls := 0
		_, _, err := e.runHelperStream(context.Background(), "fixture", true, []byte("request\n"), []byte("data"), func(_ context.Context, in io.Reader, out, _ io.Writer) error {
			calls++
			if marker == filesystemHelperFetchMarker {
				if _, err := io.WriteString(out, marker); err != nil {
					return err
				}
				if _, err := io.CopyN(io.Discard, in, int64(len(e.helper))); err != nil {
					return err
				}
			}
			if _, err := io.WriteString(out, marker); err != nil {
				return err
			}
			delivered, _ = io.ReadAll(in)
			return io.ErrUnexpectedEOF
		})
		var unknown filesystemOutcomeUnknown
		if calls != 1 || err == nil {
			t.Fatalf("expected a single failed attempt, calls %d, err %v", calls, err)
		}
		if marker == filesystemHelperFetchMarker {
			if len(delivered) != 0 || errors.As(err, &unknown) {
				t.Fatal("invalid handshake allowed a mutation")
			}
		} else if !errors.As(err, &unknown) || string(delivered) != "request\ndata" {
			t.Fatal("lost outcome must not be replayed")
		}
	}
}
