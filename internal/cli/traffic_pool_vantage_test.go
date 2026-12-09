package cli

import (
	"fugue/internal/testkit"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestTrustedVantageSSHRequiresPinnedDirectHost(t *testing.T) {
	dir := t.TempDir()
	known := filepath.Join(dir, "known_hosts")
	mustNoErr(t, os.WriteFile(known, []byte("192.0.2.30 ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIPinnedFixtureKey\n"), 0600))
	ssh := "#!/bin/sh\nprintf 'hostname 192.0.2.30\nport 22\nuserknownhostsfile " + known + "\n'\n"
	sshKeygen := "#!/bin/sh\nprintf '192.0.2.30 ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIPinnedFixtureKey\\n'\n"
	for name, script := range map[string]string{"ssh": ssh, "ssh-keygen": sshKeygen} {
		mustNoErr(t, os.WriteFile(filepath.Join(dir, name), []byte(script), 0700))
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	trusted, err := trustedVantageSSH("remote-probe")
	testkit.Requiref(t, !(err != nil || trusted.Hostname != "192.0.2.30" || !strings.Contains(trusted.KnownHosts, "ssh-ed25519")), "pinned host rejected: %+v %v", trusted, err)
	if _, err := trustedVantageSSH("-oProxyCommand=bad"); err == nil {
		t.Fatal("SSH option injection accepted")
	}
	mustNoErr(t, os.WriteFile(filepath.Join(dir, "ssh-keygen"), []byte("#!/bin/sh\nexit 1\n"), 0700))
	if _, err := trustedVantageSSH("remote-probe"); err == nil {
		t.Fatal("untrusted host accepted")
	}
}
