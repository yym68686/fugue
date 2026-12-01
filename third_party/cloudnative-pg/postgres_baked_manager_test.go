package cloudnativepg

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestBakedManagerBootstrapAndUpgrade(t *testing.T) {
	dir := t.TempDir()
	manager := filepath.Join(dir, "manager")
	baked := filepath.Join(dir, "baked")
	entry := filepath.Join(dir, "entry")
	source, err := os.ReadFile("postgres_baked_manager.sh")
	if err != nil {
		t.Fatal(err)
	}
	entryScript := strings.NewReplacer(
		"/controller/manager", manager,
		"/usr/local/libexec/cnpg-manager", baked,
	).Replace(string(source))
	writeBakedManagerFixture(t, entry, entryScript)
	writeBakedManagerFixture(t, baked, "#!/bin/sh\nprintf 'baked:%s\\n' \"$@\"\n")
	call := func(want string) {
		t.Helper()
		got, err := exec.Command("sh", entry, "two words").CombinedOutput()
		if err != nil || string(got) != want {
			t.Fatalf("startup output %q, error %v, want %q", got, err, want)
		}
	}
	call("baked:two words\n")
	target, err := os.Readlink(manager)
	if err != nil || target != baked {
		t.Fatalf("manager points to %q (%v), want %q", target, err, baked)
	}
	before, err := os.Lstat(manager)
	if err != nil {
		t.Fatal(err)
	}
	call("baked:two words\n")
	if after, err := os.Lstat(manager); err != nil || !os.SameFile(before, after) {
		t.Fatalf("second start replaced the baked link (%v)", err)
	}
	upgraded := filepath.Join(dir, "new")
	writeBakedManagerFixture(t, upgraded, "#!/bin/sh\nprintf 'upgraded:%s\\n' \"$@\"\n")
	if err := os.Rename(upgraded, manager); err != nil {
		t.Fatal(err)
	}
	call("upgraded:two words\n")

	for _, invalid := range []struct {
		name  string
		setup func() error
	}{
		{"non-executable file", func() error { return os.WriteFile(manager, []byte("#!/bin/sh\nexit 0\n"), 0600) }},
		{"foreign symlink", func() error { return os.Symlink(filepath.Join(dir, "missing"), manager) }},
		{"directory", func() error { return os.Mkdir(manager, 0700) }},
	} {
		t.Run(invalid.name, func(t *testing.T) {
			if err := os.Remove(manager); err != nil {
				t.Fatal(err)
			}
			if err := invalid.setup(); err != nil {
				t.Fatal(err)
			}
			before, err := os.Lstat(manager)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := exec.Command("sh", entry).CombinedOutput(); err == nil {
				t.Fatalf("startup accepted %s: %q", invalid.name, got)
			}
			if after, err := os.Lstat(manager); err != nil || !os.SameFile(before, after) {
				t.Fatalf("startup replaced %s (%v)", invalid.name, err)
			}
		})
	}
}

func writeBakedManagerFixture(t *testing.T, path, script string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
}
