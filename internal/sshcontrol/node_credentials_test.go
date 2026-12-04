package sshcontrol

import (
	"bytes"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"fugue/internal/managedssh"
	"fugue/internal/sshdeployment"
	"fugue/internal/sshnode"
)

func TestNodeCredentialsRemainScopedThroughRotation(test *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	target := managedssh.Target{TenantID: "tenant-a", AppID: "app-a", Namespace: "tenant-ns", PodName: "sandbox",
		PodUID: "pod-uid", Container: "workspace", ContainerID: "containerd://" + strings.Repeat("a", 64), User: "root", WorkingDirectory: "/workspace"}
	slot := managedssh.ServingSlot{ID: "ssh-" + strings.Repeat("a", 32), Namespace: "serving",
		Release:  managedssh.RuntimeRelease{NodeIdentity: "node.fixture.invalid"},
		Artifact: managedssh.Artifact{Configuration: managedssh.Configuration{Target: target, ValidUntil: now.Add(5 * time.Minute)}},
	}
	state, secrets, err := nodeTLSResources(slot, now, nil)
	if err != nil || len(secrets) != 2 {
		test.Fatal("issue slot credentials", err)
	}
	if secrets[0].Name != sshdeployment.NodeSecretName(slot.ID) || secrets[1].Name != sshdeployment.GatewaySecretName(slot.ID) {
		test.Fatal("incorrect projection order")
	}
	for _, secret := range secrets {
		if _, exposed := secret.Data["ca.key"]; exposed {
			test.Fatal("CA private key mounted outside issuer state")
		}
		if _, err := tls.X509KeyPair(secret.Data["tls.crt"], secret.Data["tls.key"]); err != nil {
			test.Fatal("invalid projected leaf", err)
		}
	}
	if _, present := secrets[1].Data["policy.json"]; present {
		test.Fatal("gateway can access agent policy")
	}
	fingerprint := func(leaf, key []byte) string {
		pair, err := tls.X509KeyPair(leaf, key)
		if err != nil {
			test.Fatal(err)
		}
		sum := sha256.Sum256(pair.Leaf.RawSubjectPublicKeyInfo)
		return hex.EncodeToString(sum[:])
	}
	previousPin := fingerprint(state["gateway.crt"], state["gateway.key"])
	rotation := now.Add(13 * time.Hour)
	slot.Artifact.Configuration.ValidUntil = rotation.Add(5 * time.Minute)
	next, projections, err := nodeTLSResources(slot, rotation, state)
	if err != nil || !bytes.Equal(next["ca.pem"], state["ca.pem"]) || bytes.Equal(next["gateway.crt"], state["gateway.crt"]) ||
		!bytes.Equal(next["gateway.key"], state["gateway.key"]) {
		test.Fatal("rotation did not retain CA and issue new leaf", err)
	}
	var policy sshnode.Policy
	if err := json.Unmarshal(projections[0].Data["policy.json"], &policy); err != nil || policy.Schema != sshnode.LocalPolicySchema || len(policy.Bindings) != 1 {
		test.Fatal("renewal changed the scope of the pin", err)
	}
	if policy.Bindings[0].PeerSHA256 != fingerprint(next["gateway.crt"], next["gateway.key"]) || policy.Bindings[0].PeerSHA256 != previousPin {
		test.Fatal("still-valid historical leaf loses its pin during asynchronous projection")
	}
	for _, binding := range policy.Bindings {
		if binding.Target != target || !binding.ExpiresAt.Equal(slot.Artifact.Configuration.ValidUntil) {
			test.Fatal("rotation widened target or extended authorization")
		}
	}
	retry, _, err := nodeTLSResources(slot, rotation, next)
	if err != nil || !equalNodeCredentials(retry, next) {
		test.Fatal("retry minted unrelated leaves", err)
	}
	previous, err := tls.X509KeyPair(state["gateway.crt"], state["gateway.key"])
	if err != nil || !previous.Leaf.NotAfter.Before(now.Add(25*time.Hour)) {
		test.Fatal("historical leaf does not expire", err)
	}
	slot.ID = "ssh-" + strings.Repeat("b", 32)
	if _, _, err := nodeTLSResources(slot, rotation, next); err == nil {
		test.Fatal("new slot cannot adopt another slot's authority")
	}
	fresh, _, err := nodeTLSResources(slot, rotation, nil)
	if err != nil || fingerprint(fresh["gateway.crt"], fresh["gateway.key"]) == previousPin {
		test.Fatal("successor slot reused gateway key", err)
	}
}
