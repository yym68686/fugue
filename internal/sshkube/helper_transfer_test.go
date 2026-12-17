package sshkube

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"fugue/internal/managedssh"
)

func TestHelperTransfer(t *testing.T) {
	if len(compressHelper([]byte("tiny"))) != 0 {
		t.Fatal("do not send an expanded representation")
	}
	raw := []byte("#!/bin/sh\nprintf 'args=%s\\n' \"$*\"\ncat\n#" + strings.Repeat("test-binary", 4096))
	compressed := compressHelper(raw)
	if len(compressed) == 0 {
		t.Fatal("expected a smaller helper")
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(raw))
	for _, tc := range []struct {
		name                 string
		gzip, local, corrupt bool
		want                 byte
	}{
		{"compressed", true, false, false, 'Z'},
		{"unavailable decoder", false, false, false, 'R'},
		{"already on node", true, true, false, 'R'},
		{"wrong digest", true, false, true, 'Z'},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			script := strings.ReplaceAll(helperBootstrap, "/tmp/fugue-ssh.", root+"/fugue-ssh.")
			size, arg := len(compressed), ""
			data := compressed
			if tc.local {
				size = 0
				arg = "--bound-target=exact target"
			}
			if tc.want == 'R' {
				data = raw
			}
			expected := digest
			if tc.corrupt {
				expected = strings.Repeat("0", 64)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "sh", "-c", script, "fixture", strconv.Itoa(len(raw)), expected, strconv.Itoa(size), arg)
			if !tc.gzip {
				if err := os.WriteFile(filepath.Join(root, "gzip"), []byte("#!/bin/sh\nexit 1\n"), 0700); err != nil {
					t.Fatal(err)
				}
				cmd.Env = append(os.Environ(), "PATH="+root+":"+os.Getenv("PATH"))
			}
			in, err := cmd.StdinPipe()
			if err != nil {
				t.Fatal(err)
			}
			out, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			if err = cmd.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() {
				_ = in.Close()
				_ = out.Close()
				if cmd.ProcessState == nil {
					cancel()
					_ = cmd.Wait()
				}
			}()
			var marker [1]byte
			if _, err = io.ReadFull(out, marker[:]); err != nil || marker[0] != tc.want {
				t.Fatalf("encoding = %q, err %v", marker, err)
			}
			if _, err = in.Write(data); err != nil {
				t.Fatal(err)
			}
			if !tc.corrupt {
				ready := make([]byte, len(helperReady))
				if _, err = io.ReadFull(out, ready); err != nil || string(ready) != helperReady {
					t.Fatalf("helper not ready %q, err %v", ready, err)
				}
				if _, err = io.WriteString(in, "control\x00payload"); err != nil {
					t.Fatal(err)
				}
			}
			_ = in.Close()
			body, err := io.ReadAll(out)
			if err != nil {
				t.Fatal(err)
			}
			err = cmd.Wait()
			if tc.corrupt {
				if err == nil || len(body) > 0 {
					t.Fatalf("started unverified helper %q", body)
				}
			} else if err != nil || string(body) != "args="+arg+"\ncontrol\x00payload" {
				t.Fatalf("transfer changed request, args or response %q, %v, %s", body, err, stderr.String())
			}
			entries, err := os.ReadDir(root)
			if err != nil {
				t.Fatal(err)
			}
			for _, f := range entries {
				if f.Name() != "gzip" {
					t.Fatalf("helper persisted in tenant container %q", f.Name())
				}
			}
		})
	}
}

func TestTransferWritesOnlySelectedHelper(t *testing.T) {
	for _, tc := range []struct{ selection, want string }{{"Z", "packed"}, {"R", "plain"}} {
		input := strings.NewReader(tc.selection + helperReady + "next")
		var output bytes.Buffer
		stream := struct {
			io.Reader
			io.Writer
		}{input, &output}
		if err := transferHelper(stream, []byte("plain"), []byte("packed")); err != nil {
			t.Fatal(err)
		}
		if output.String() != tc.want || input.Len() != len("next") {
			t.Fatalf("invalid %q selection or payload boundary: %q, %d", tc.selection, output.String(), input.Len())
		}
	}
}

func TestHelperRefusesInvalidNegotiation(t *testing.T) {
	for _, encoding := range []string{"Z", "?"} {
		executor := Kubernetes{helper: []byte("original"), compressed: []byte("small")}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		sent := make(chan int, 1)
		_, err := executor.startHelper(ctx, ctx, managedssh.Target{}, true, func(_ context.Context, cmd []string, in io.Reader, out io.Writer) error {
			if cmd[6] != "0" {
				return fmt.Errorf("local helper offered compression")
			}
			if _, err := io.WriteString(out, encoding); err != nil {
				return err
			}
			data, _ := io.ReadAll(in)
			sent <- len(data)
			return nil
		})
		if err == nil {
			t.Fatal("accepted invalid encoding")
		}
		select {
		case n := <-sent:
			if n != 0 {
				t.Fatalf("unexpectedly sent %d helper bytes", n)
			}
		case <-ctx.Done():
			t.Fatal("bootstrap blocked after refusal")
		}
		cancel()
	}
}
