package backupworker

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"fugue/internal/backuprestore"
)

// This lab deliberately separates the artifact and the reader. The only
// bridge is an in-memory HTTP object repository and the recorded catalog.
// Snapshot publication and CSI are simulated. The filesystems are real.
func TestServiceVolumeExt4Rehearsal(t *testing.T) {
	image := os.Getenv("FUGUE_TEST_E2FSPROGS_IMAGE")
	if image == "" {
		t.Skip("supply the local Docker content ID of a Linux image with e2fsprogs")
	}
	if !regexp.MustCompile(`^sha256:[0-9a-f]{64}$`).MatchString(image) {
		t.Fatal("expected a local Docker image ID")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	lab := func(script string) *exec.Cmd {
		return exec.CommandContext(ctx, "docker", "run", "--pull=never", "--rm", "-i", "--network=none", "--read-only", "--cap-drop=ALL",
			"--security-opt=no-new-privileges", "--user", "65532:65532", "--tmpfs", "/lab:rw,noexec,nosuid,nodev,size=80m,mode=1777",
			"--workdir", "/lab", "--entrypoint", "/bin/sh", image, "-ceu", script)
	}
	// B is alive during the entire A operation. Its writer independently
	// publishes a new marker after A has reached its recovery point.
	neighbor := lab(`
		mkdir b
		echo B-before > b/marker
		truncate -s 16M b.img
		mke2fs -q -t ext4 -F -d b b.img
		echo ready
		read signal
		test "$signal" = advance
		echo B-after > new
		debugfs -w -R 'write new /later' b.img >/dev/null 2>&1
		sha256sum b.img > fingerprint
		echo committed
		read signal
		test "$signal" = verify
		sha256sum -c fingerprint >/dev/null
		test "$(debugfs -R 'cat /later' b.img 2>/dev/null)" = B-after
		test "$(debugfs -R 'cat /marker' b.img 2>/dev/null)" = B-before
		echo verified
	`)
	toB, err := neighbor.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer toB.Close()
	fromB, err := neighbor.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var diag bytes.Buffer
	neighbor.Stderr = &diag
	if err = neighbor.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if neighbor.ProcessState == nil {
			_ = toB.Close()
			_ = neighbor.Wait()
		}
	}()
	reader := bufio.NewReader(fromB)
	step := func(signal, want string) {
		t.Helper()
		if signal != "" {
			if _, err := fmt.Fprintln(toB, signal); err != nil {
				t.Fatal(err)
			}
		}
		line, err := reader.ReadString('\n')
		if err != nil || strings.TrimSpace(line) != want {
			_ = toB.Close()
			_ = neighbor.Wait()
			t.Fatalf("neighbor: %s %v %s", line, err, diag.String())
		}
	}
	step("", "ready")
	s := newSnapshotLab(t)
	engine, run := s.run(t)
	// A later write modifies the original after a complete ext4 image has
	// been read. Docker removes the source before an isolated clone starts.
	source := lab(`
		mkdir a
		echo A-before > a/marker
		ln a/marker a/hard
		ln -s marker a/link
		chmod 0640 a/marker
		touch -d @1700000000 a/marker
		truncate -s 4194304 a/sparse
		echo tail >> a/sparse
		mkdir a/small
		i=0
		while test "$i" -lt 500; do echo "file-$i" > "a/small/$i"; i=$((i+1)); done
		truncate -s 16M a.img
		mke2fs -q -t ext4 -F -d a a.img
		cat a.img
		echo A-after > new
		debugfs -w -R 'write new /later' a.img >/dev/null 2>&1
		test "$(debugfs -R 'cat /later' a.img 2>/dev/null)" = A-after
	`)
	source.Stderr = os.Stderr
	if s.block, err = source.Output(); err != nil || len(s.block) != 16<<20 {
		t.Fatal("ext4 source", err, len(s.block))
	}
	step("advance", "committed")
	s.transferred = "" // the lab does not measure a real Longhorn upload
	outputs, err := engine.RunService(ctx, run, s.app)
	if err != nil || len(outputs) != 1 {
		t.Fatal("artifact", err)
	}
	a := outputs[0]
	s.block, s.backup, s.snapshot = nil, nil, nil
	s.app.Spec.PersistentStorage = nil
	raw, err := RecoveryConfig(ctx, s.backend, a)
	if err != nil {
		t.Fatal(err)
	}
	proof, err := backuprestore.ExpectedProof(raw, a.LogicalBytes)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate the block restoration performed by Longhorn. Never use a
	// source-side byte, a service token, or invoke a live cluster here.
	var cfg struct {
		Blocks []struct {
			Offset        int
			BlockChecksum string
		}
	}
	if err = json.Unmarshal(raw, &cfg); err != nil {
		t.Fatal(err)
	}
	clone := make([]byte, proof.Size)
	for _, b := range cfg.Blocks {
		resp, err := http.Get(s.backend.Endpoint + "/blocks/" + b.BlockChecksum + ".blk")
		if err != nil {
			t.Fatal(err)
		}
		z, err := gzip.NewReader(resp.Body)
		if err != nil {
			_ = resp.Body.Close()
			t.Fatal(err)
		}
		n, err := io.ReadFull(z, clone[b.Offset:b.Offset+int(proof.BlockSize)])
		_ = z.Close()
		_ = resp.Body.Close()
		if err != nil || int64(n) != proof.BlockSize {
			t.Fatal("partial block", err)
		}
	}
	if err = proof.Verify(bytes.NewReader(clone)); err != nil {
		t.Fatal(err)
	}
	// Verify the download in an independent process with just the catalog
	// fields exportable from a database backup. No access to the source
	// service, its API, or object credentials is needed by this verifier.
	anchor, err := json.Marshal(map[string]string{
		"id": a.ID, "tenant_id": a.TenantID, "project_id": a.ProjectID, "app_id": a.AppID,
		"backend_id": a.BackendID, "manifest_object_key": a.ManifestObjectKey, "manifest_digest": a.ManifestDigest,
	})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	command := []string{"run", "../../scripts/verify-service-recovery"}
	for i, data := range [][]byte{anchor, s.manifest, raw, clone} {
		name := filepath.Join(dir, fmt.Sprintf("object-%d", i))
		if err := os.WriteFile(name, data, 0600); err != nil {
			t.Fatal(err)
		}
		command = append(command, name)
	}
	verdict, err := exec.CommandContext(ctx, "go", command...).CombinedOutput()
	var result struct {
		ID       string `json:"id"`
		Revision string `json:"source_revision"`
		Verified bool   `json:"restored_image_verified"`
	}
	if err != nil || json.Unmarshal(verdict, &result) != nil || !result.Verified || result.ID != a.ID || result.Revision != a.Target.SourceRevision {
		t.Fatalf("offline verification: %v %s", err, verdict)
	}
	t.Log("independent recovery catalog and restored image verified offline")
	if bytes.Contains(clone, []byte("B-after")) || bytes.Contains(clone, []byte("B-before")) || bytes.Contains(clone, []byte("A-after")) {
		t.Fatal("extraneous data in isolated clone")
	}
	verify := lab(`
		cat > clone.img
		e2fsck -fn clone.img
		readfs() { debugfs -R "$1" clone.img 2>/dev/null; }
		test "$(readfs 'cat /marker')" = A-before
		test "$(readfs 'cat /hard')" = A-before
		test -z "$(readfs 'stat /later')"
		readfs 'stat /marker' | grep -E 'Mode: +0640'
		readfs 'stat /marker' | grep -E 'User: +65532 +Group: +65532'
		readfs 'stat /marker' | grep -E 'mtime: 0x6553f100'
		readfs 'stat /hard' | grep -E 'Links: +2 '
		readfs 'stat /link' | grep 'Fast link dest: "marker"'
		readfs 'stat /sparse' | grep -E 'Size: 4194309$'
		readfs 'stat /sparse' | grep -E 'Blockcount: +[1-9]$'
		test "$(readfs 'cat /sparse' | tail -c 5)" = tail
		readfs 'rdump /small .'
		i=0
		while test "$i" -lt 500; do read actual < "small/$i"; test "$actual" = "file-$i"; i=$((i+1)); done
	`)
	verify.Stdin = bytes.NewReader(clone)
	out, err := verify.CombinedOutput()
	if err != nil {
		t.Fatalf("isolated ext4 read: %v %s", err, out)
	}
	step("verify", "verified")
	if err := neighbor.Wait(); err != nil {
		t.Fatalf("%v %s", err, diag.String())
	}
	t.Logf("ext4 proof %d bytes, %d data blocks. A-before and 500 files present, A-after absent. B process and volume unchanged.\n%s", proof.Size, len(cfg.Blocks), out)
}
