package hostenrollment

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestHostRegistrationAndAuthority(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(IssuerEnv, base64.StdEncoding.EncodeToString(der))
	now := time.Now()
	hash := strings.Repeat("b", 64)
	p := Statement{Action: "inspect", Arch: "amd64", Archive: hash, Boot: "11111111-1111-1111-1111-111111111111", Expires: now.Unix() + 900, Head: hash[:40], Issued: now.Unix(), Machine: "machine-a", Manager: hash, Manifest: hash, Node: "node-a", Predecessor: "absent", Repository: "example/platform", Revision: hash[:40], Schema: "fugue.edge-host-command/v1", Updater: "updater-a"}
	sign := func(p Statement) map[string]string {
		b, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		return map[string]string{"statement": base64.StdEncoding.EncodeToString(b), "signature": hex.EncodeToString(ed25519.Sign(priv, b))}
	}
	check := func(m map[string]string) error { return Validate(Task, m, p.Updater, p.Machine, p.Node, now) }
	for _, action := range []string{"inspect", "enroll"} {
		p.Action = action
		if err := check(sign(p)); err != nil {
			t.Fatal(err)
		}
	}
	upgrade := p
	upgrade.Predecessor = strings.Repeat("c", 64)
	if err := check(sign(upgrade)); err != nil {
		t.Fatal(err)
	}
	for _, prev := range []string{hash, "", "latest"} {
		upgrade.Predecessor = prev
		if check(sign(upgrade)) == nil {
			t.Fatalf("accepted invalid manager predecessor %q", prev)
		}
	}
	role := p
	role.Action = "check-role"
	role.Role = "edge"
	role.Predecessor = hash
	role.Budget = 256 << 20
	checkRole := func(m map[string]string) error {
		return Validate(Prepare, m, role.Updater, role.Machine, role.Node, now)
	}
	if err := checkRole(sign(role)); err != nil {
		t.Fatal(err)
	}
	if checkRole(sign(p)) == nil || check(sign(role)) == nil {
		t.Fatal("interchanged enrollment and preparation")
	}
	role.Action = "prepare-role"
	role.Role = "dns"
	if err := checkRole(sign(role)); err != nil {
		t.Fatal(err)
	}
	for _, modify := range []func(*Statement){
		func(s *Statement) { s.Budget = 0 }, func(s *Statement) { s.Role = "runtime" }, func(s *Statement) { s.Predecessor = "absent" }, func(s *Statement) { s.Action = "start" },
	} {
		bad := role
		modify(&bad)
		if checkRole(sign(bad)) == nil {
			t.Fatal("accepted unsafe host preparation")
		}
	}
	for name, change := range map[string]func(*Statement){
		"machine":           func(q *Statement) { q.Machine = "b" },
		"node":              func(q *Statement) { q.Node = "b" },
		"updater":           func(q *Statement) { q.Updater = "b" },
		"operation":         func(q *Statement) { q.Action = "apply" },
		"predecessor":       func(q *Statement) { q.Predecessor = hash },
		"authority":         func(q *Statement) { q.Repository = "bad/../target" },
		"manifest":          func(q *Statement) { q.Manifest = "" },
		"unsigned interval": func(q *Statement) { q.Expires++ },
		"expiry":            func(q *Statement) { q.Expires = now.Unix() },
		"future":            func(q *Statement) { q.Issued++ },
	} {
		t.Run(name, func(t *testing.T) {
			other := p
			change(&other)
			if check(sign(other)) == nil {
				t.Fatal("unsafe enrollment accepted")
			}
		})
	}
	injected := sign(p)
	injected["policy_json"] = "{}"
	if check(injected) == nil {
		t.Fatal("unknown payload field accepted")
	}
	replaced := sign(p)
	replaced["signature"] = strings.Repeat("0", 128)
	if check(replaced) == nil {
		t.Fatal("signature was not verified")
	}
	t.Setenv(IssuerEnv, "")
	if Issuer() != "" || check(sign(p)) == nil {
		t.Fatal("unconfigured deployment has no issuer")
	}
}
