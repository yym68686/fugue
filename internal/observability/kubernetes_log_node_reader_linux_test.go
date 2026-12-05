//go:build linux

package observability

import (
	"compress/gzip"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func newNodeReaderFixture(t *testing.T) (*nodeLogReader, kubernetesLogTarget, string) {
	t.Helper()
	root := t.TempDir()
	target := kubernetesLogTarget{pod: corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "fixture-ns", Name: "fixture-pod", UID: "fixture-uid"},
		Spec:       corev1.PodSpec{NodeName: "fixture-node"},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "app", RestartCount: 1,
			LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{}}}}},
	}, container: "app"}
	dir := filepath.Join(root, "fixture-ns_fixture-pod_fixture-uid", "app")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	reader, err := newNodeLogReader(root, "fixture-node")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	return reader, target, dir
}

func TestNodeLogReadsLocalCurrentPreviousAndGzipOrder(t *testing.T) {
	reader, target, dir := newNodeReaderFixture(t)
	for name, line := range map[string]string{
		"0.log": "2026-01-01T00:00:00Z stderr F previous\n",
		"1.log": "2026-01-01T00:00:01Z stderr F tail\n2026-01-01T00:00:02Z stdout F now\n",
		"2.log": "2026-01-01T00:00:03Z stderr F different restart\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(line), 0600); err != nil {
			t.Fatal(err)
		}
	}
	file, err := os.Create(filepath.Join(dir, "1.log.20260101-000001.gz"))
	if err != nil {
		t.Fatal(err)
	}
	z := gzip.NewWriter(file)
	_, err = io.WriteString(z, "2026-01-01T00:00:00Z stderr P rotated-\n")
	if err != nil || z.Close() != nil || file.Close() != nil {
		t.Fatal("failed to write fixture archive")
	}
	read := func(target kubernetesLogTarget) string {
		t.Helper()
		stream, err := reader.open(t.Context(), target, 1024)
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		body, err := io.ReadAll(stream)
		if err != nil {
			t.Fatal(err)
		}
		return string(body)
	}
	if got := read(target); got != "2026-01-01T00:00:00Z rotated-tail\n2026-01-01T00:00:02Z now\n" {
		t.Fatalf("missed or reordered rotation and CRI stream fragments: %q", got)
	}
	target.previous = true
	if got := read(target); !strings.HasSuffix(got, " previous\n") || strings.Contains(got, "now") {
		t.Fatalf("previous restart has incorrect contents: %q", got)
	}
}

func TestNodeLogDoesNotFollowSymlinksOrOpenNonRegularLogFiles(t *testing.T) {
	reader, target, dir := newNodeReaderFixture(t)
	outside := filepath.Join(t.TempDir(), "unrelated.log")
	if err := os.WriteFile(outside, []byte("unrelated"), 0600); err != nil {
		t.Fatal(err)
	}
	name := filepath.Join(dir, "1.log")
	if err := os.Symlink(outside, name); err != nil {
		t.Fatal(err)
	}
	if stream, err := reader.open(t.Context(), target, 1024); err == nil || stream != nil {
		t.Fatal("reader followed a symbolic link")
	}
	if err := os.Remove(name); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mkfifo(name, 0600); err != nil {
		t.Fatal(err)
	}
	if stream, err := reader.open(t.Context(), target, 1024); err == nil || stream != nil {
		t.Fatal("reader accepted a non-regular log source")
	}
	target.pod.Spec.NodeName = "another-node"
	if stream, err := reader.open(t.Context(), target, 1024); err == nil || stream != nil || logReadErrorClass(err) != "rotation_identity_invalid" {
		t.Fatal("reader accepted metadata from another node")
	}
}
