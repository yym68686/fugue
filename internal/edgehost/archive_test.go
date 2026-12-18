package edgehost

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"os"
	"path/filepath"
	"testing"
)

func TestStageChecksAllEntriesBeforeSelection(t *testing.T) {
	for _, extra := range []string{"", "../outside", "bin/extra", "bin/haproxy", "authority/ca.pem", "link"} {
		t.Run("payload-"+filepath.Base(extra), func(t *testing.T) {
			var buf bytes.Buffer
			z := gzip.NewWriter(&buf)
			w := tar.NewWriter(z)
			names := append([]string{"manifest.json"}, allowedFiles...)
			if extra != "" {
				names = append(names, extra)
			}
			for _, name := range names {
				h := tar.Header{Name: name, Size: 1, Mode: 0600, Typeflag: tar.TypeReg}
				if name == "link" {
					h.Typeflag, h.Name, h.Linkname, h.Size = tar.TypeSymlink, "bin/fugue-edge-host", "/etc/hosts", 0
				}
				if err := w.WriteHeader(&h); err != nil {
					t.Fatal(err)
				}
				if h.Size != 0 {
					if _, err := w.Write([]byte("x")); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			if err := z.Close(); err != nil {
				t.Fatal(err)
			}
			root := t.TempDir()
			dir := filepath.Join(root, "candidate")
			if err := os.Mkdir(dir, 0700); err != nil {
				t.Fatal(err)
			}
			err := extract(dir, &buf)
			if extra == "" && err != nil {
				t.Fatal(err)
			}
			if extra != "" && err == nil {
				t.Fatal("unexpected package file accepted")
			}
			if _, err := os.Stat(filepath.Join(root, "outside")); !os.IsNotExist(err) {
				t.Fatal("escaped stage")
			}
		})
	}
}

func TestRoleConfigurationPinsAuthorityAndBudget(t *testing.T) {
	dir := t.TempDir()
	auth := filepath.Join(dir, "authority")
	if err := os.Mkdir(auth, 0700); err != nil {
		t.Fatal(err)
	}
	put := func(n, s string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, n), []byte(s), 0600); err != nil {
			t.Fatal(err)
		}
	}
	env := "FUGUE_API_URL=https://control.example.test\nFUGUE_DNS_BOOTSTRAP_CA_FILE=/etc/control.pem\nFUGUE_DNS_BOOTSTRAP_IP=127.0.0.1\nFUGUE_DNS_TCP_ADDR=0.0.0.0:53\nFUGUE_DNS_UDP_ADDR=0.0.0.0:53\n"
	put("dns.env", env)
	put("authority/zone.pem", "a")
	put("budget.conf", "[Service]\nMemoryMax=134217728\n")
	hash, err := Configuration(dir, "dns", "dns")
	if err != nil {
		t.Fatal(err)
	}
	empty, err := installedConfiguration(t.TempDir(), "dns", "off")
	if err != nil {
		t.Fatal(err)
	}
	if disabled, err := Configuration(dir, "dns", "off"); err != nil || disabled != empty {
		t.Fatalf("disabling DNS should stage an empty generation without moving credentials: %s %v", disabled, err)
	}
	if _, err = installedConfiguration(dir, "dns", "off"); err == nil {
		t.Fatal("disabled service still has launch data")
	}
	put("authority/zone.pem", "b")
	if got, err := Configuration(dir, "dns", "dns"); err != nil || got == hash {
		t.Fatal("missed authority change")
	}
	for _, s := range []string{"PATH=/tmp", "FUGUE_DNS_UDP_ADDR=0.0.0.0:15353", "FUGUE_OPTIONS=--one --two"} {
		put("dns.env", env+s+"\n")
		if _, err = Configuration(dir, "dns", "dns"); err == nil {
			t.Fatalf("accepted ambiguous environment %q", s)
		}
	}
	put("dns.env", env)
	put("budget.conf", "[Service]\nMemoryMax=infinity\n")
	if _, err = Configuration(dir, "dns", "dns"); err == nil {
		t.Fatal("unbounded service")
	}
}
