package edge

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

func TestEventCertificateList(t *testing.T) {
	material := []byte("one platform identity")
	certs := make(map[string][]byte)
	for n := range 235 {
		certs[fmt.Sprintf("site%03d.sites.example.test", n)] = slices.Clone(material)
	}
	certs["isolated.example.test"] = []byte("separate")
	entries := hostCertEntries(certs)
	if len(entries) != 2 {
		t.Fatalf("235 names share one identity, got %d total stores", len(entries))
	}
	records := strings.Split(strings.TrimSuffix(entries.list(), "\n"), "\n")
	if len(records) != 2 {
		t.Fatalf("expected two entries, got %d", len(records))
	}
	slices.Reverse(records)
	show := "# certificates.list\n" + strings.Join(records, "\n") + "\n\n"
	if err := verifyHostList(strings.NewReader(show), entries); err != nil {
		t.Fatal(err)
	}
	for name, raw := range map[string]string{
		"short":           strings.TrimSuffix(show, "\n"),
		"extra name":      strings.Replace(show, "site100.", "extra.test site100.", 1),
		"missing name":    strings.Replace(show, "site099.sites.example.test ", "", 1),
		"duplicate store": strings.Replace(show, records[0], records[1], 1),
		"trailing data":   show + "unknown\n",
		"unknown store":   strings.Replace(show, "sni-", "x-", 1),
	} {
		if verifyHostList(strings.NewReader(raw), entries) == nil {
			t.Fatalf("accepted %s in proxy inventory", name)
		}
	}
}

func TestEventCertificateListScalesWithNameBytes(t *testing.T) {
	pems := map[string][]byte{}
	for i := range 2000 {
		host := "site" + fmt.Sprint(i) + "." + strings.Repeat("a", 60) + "." + strings.Repeat("b", 60) + ".test"
		pems[host] = []byte("same")
	}
	entries := hostCertEntries(pems)
	seen := map[string]bool{}
	for _, e := range entries {
		if len(e.line()) >= eventBufferBytes || len(e.hosts) == 0 || len(e.hosts) >= 2048 {
			t.Fatalf("record exceeds HAProxy command limits: names=%d bytes=%d", len(e.hosts), len(e.line()))
		}
		for _, name := range e.hosts {
			if seen[name] || pems[name] == nil {
				t.Fatalf("duplicate or unknown host %s", name)
			}
			seen[name] = true
		}
	}
	if len(seen) != len(pems) || len(entries) >= len(seen) {
		t.Fatalf("placed %d of %d names in %d stores", len(seen), len(pems), len(entries))
	}
	if entries.list() != hostCertEntries(pems).list() {
		t.Fatal("store selection depended on map order")
	}
}
