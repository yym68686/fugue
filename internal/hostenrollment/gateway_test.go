package hostenrollment

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"math/big"
	"strings"
	"testing"
	"time"
)

func TestGatewayPinning(t *testing.T) {
	now := time.Unix(1700000000, 0)
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(IssuerEnv, base64.StdEncoding.EncodeToString(der))
	pair := Pair{Generation: 1, Group: "group-a", Port: 16445, Sender: "a", SenderIP: "100.64.3.2", Receiver: "b", ReceiverIP: "100.64.3.3"}
	create := GatewayStatement{Action: "create-identity", Schema: "fugue.edge-gateway-command/v1", Machine: "machine-a", Updater: "updater-a", Node: "a", Issued: now.Unix(), Expires: now.Add(time.Minute).Unix(), Head: strings.Repeat("a", 40), Boot: "12345678-0000-0000-0000-000000000000", Pair: pair}
	check := func(p GatewayStatement) error {
		raw, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		sig := ed25519.Sign(key, raw)
		return Validate(Gateway, map[string]string{"statement": base64.StdEncoding.EncodeToString(raw), "signature": hex.EncodeToString(sig)}, create.Updater, create.Machine, create.Node, now)
	}
	if err = check(create); err != nil {
		t.Fatal(err)
	}
	server, serverKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{SerialNumber: big.NewInt(10), NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, DNSNames: []string{pair.san("receiver")}}
	cert, err := x509.CreateCertificate(rand.Reader, tpl, tpl, server, serverKey)
	if err != nil {
		t.Fatal(err)
	}
	bind := create
	bind.Action = "bind-peer"
	bind.Local = strings.Repeat("e", 64)
	bind.Peer = base64.StdEncoding.EncodeToString(cert)
	bind.Projection = strings.Repeat("f", 64)
	if err = check(bind); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*GatewayStatement){
		"expired":         func(p *GatewayStatement) { p.Expires = now.Unix() },
		"other recipient": func(p *GatewayStatement) { p.Pair.Receiver = "unrelated" },
		"other port":      func(p *GatewayStatement) { p.Pair.Port++ },
		"wrong member":    func(p *GatewayStatement) { p.Node = "b" },
		"wrong role":      func(p *GatewayStatement) { p.Pair.Sender, p.Pair.Receiver = p.Pair.Receiver, p.Pair.Sender },
		"stale key":       func(p *GatewayStatement) { p.Pair.Generation++ },
		"no projection":   func(p *GatewayStatement) { p.Projection = "" },
		"wrong boot":      func(p *GatewayStatement) { p.Boot = "unknown" },
		"arbitrary leaf":  func(p *GatewayStatement) { p.Peer = base64.StdEncoding.EncodeToString(der) },
		"key in create":   func(p *GatewayStatement) { p.Action = create.Action },
		"public":          func(p *GatewayStatement) { *p = create; p.Pair.ReceiverIP = "203.0.113.7" },
		"one endpoint":    func(p *GatewayStatement) { *p = create; p.Pair.SenderIP = p.Pair.ReceiverIP },
	} {
		bad := bind
		change(&bad)
		if err := check(bad); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
}
