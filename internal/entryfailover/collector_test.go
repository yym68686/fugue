package entryfailover

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fugue/internal/testkit"
	"strings"
	"testing"
)

func TestProbeRPCRequiresSignedScopedRequest(t *testing.T) {
	public, private := testkit.Must2(ed25519.GenerateKey(rand.Reader))(t)
	der := testkit.Must(x509.MarshalPKIXPublicKey(public))(t)
	verificationKey := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})
	policy := testPolicy()
	policy.Vantages = append(policy.Vantages, Vantage{ID: "remote", Transport: "ssh", SSHHost: "separate", BinaryPath: "/usr/local/bin/fugue-entry-failover", PublicKeyPath: "/etc/fugue-entry-failover/signing.pub"})
	signed := testkit.Must(Sign(policy, "signer", private))(t)
	request := ProbeRPCRequest{Schema: PolicySchema, SignedPolicy: signed, TargetID: "west", VantageID: "remote", Nonce: strings.Repeat("a", 32)}
	raw, _ := json.Marshal(request)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := ProbeRPC(ctx, raw, verificationKey); err == nil || !strings.Contains(err.Error(), "deadline") {
		t.Fatalf("cancelled but signed request did not reach bounded probe: %v", err)
	}
	request.TargetID = "outside"
	raw, _ = json.Marshal(request)
	testkit.WantErr(t, testkit.Err(ProbeRPC(context.Background(), raw, verificationKey)), "outside target accepted")
	request.TargetID = "west"
	request.SignedPolicy.Policy.Targets[0].Address = "192.0.2.99"
	raw, _ = json.Marshal(request)
	testkit.WantErr(t, testkit.Err(ProbeRPC(context.Background(), raw, verificationKey)), "tampered policy accepted")
	request = ProbeRPCRequest{Schema: PolicySchema, SignedPolicy: signed, TargetID: "west", VantageID: "remote", Nonce: strings.Repeat("a", 32)}
	raw, _ = json.Marshal(request)
	testkit.WantErr(t, testkit.Err(ProbeRPC(context.Background(), append(raw, []byte(" {}")...), verificationKey)), "trailing data accepted")
}
