package sshcontrol

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"fugue/internal/managedssh"
	"fugue/internal/sshdeployment"
	"fugue/internal/sshnode"

	"fugue/internal/testkit"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestNodeCredentialsRemainScopedThroughRotation(test *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	target := managedssh.Target{TenantID: "tenant-a", AppID: "app-a", Namespace: "tenant-ns", PodName: "sandbox", PodUID: "pod-uid", Container: "workspace", ContainerID: "containerd://" + strings.Repeat("a", 64), User: "root", WorkingDirectory: "/workspace"}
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
	testkit.WantErr(test, testkit.Err2(nodeTLSResources(slot, rotation, next)), "new slot cannot adopt another slot's authority")
	fresh, _, err := nodeTLSResources(slot, rotation, nil)
	if err != nil || fingerprint(fresh["gateway.crt"], fresh["gateway.key"]) == previousPin {
		test.Fatal("successor slot reused gateway key", err)
	}
}

func TestPublishLocalNodeAuthorizationKeepsExactBinding(test *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	slot := managedssh.ServingSlot{ID: "ssh-" + strings.Repeat("a", 32), Namespace: "serving",
		Release: managedssh.RuntimeRelease{NodeIdentity: "node.fixture.invalid"},
		Artifact: managedssh.Artifact{Configuration: managedssh.Configuration{
			Target:     managedssh.Target{TenantID: "tenant-a", AppID: "app-a", Namespace: "tenant-ns", PodName: "sandbox", PodUID: "pod-uid", Container: "workspace", ContainerID: "containerd://" + strings.Repeat("a", 64), User: "root", WorkingDirectory: "/workspace"},
			ValidUntil: now.Add(managedssh.GrantLifetime),
		}},
	}
	_, secrets, err := nodeTLSResources(slot, now, nil)
	if err != nil {
		test.Fatal(err)
	}
	agent := secrets[0]
	cluster := fake.NewClientset(&agent)
	runtime := &KubernetesRuntime{client: cluster}
	ctx := context.Background()
	slot.Artifact.Configuration.ValidUntil = slot.Artifact.Configuration.ValidUntil.Add(2 * time.Minute)
	if err := runtime.publishNodeAuthorization(ctx, slot); err != nil {
		test.Fatal(err)
	}
	saved, err := cluster.CoreV1().Secrets(slot.Namespace).Get(ctx, agent.Name, metav1.GetOptions{})
	if err != nil {
		test.Fatal(err)
	}
	for _, k := range []string{"ca.pem", "tls.crt", "tls.key"} {
		if !bytes.Equal(saved.Data[k], agent.Data[k]) {
			test.Fatal("authorization renewal changed a credential")
		}
	}
	var before, after sshnode.Policy
	if json.Unmarshal(agent.Data["policy.json"], &before) != nil || json.Unmarshal(saved.Data["policy.json"], &after) != nil ||
		len(after.Bindings) != 1 || !after.Bindings[0].ExpiresAt.Equal(slot.Artifact.Configuration.ValidUntil) {
		test.Fatal("policy did not get the renewed artifact's exact deadline")
	}
	before.Bindings[0].ExpiresAt = after.Bindings[0].ExpiresAt
	if before.Bindings[0] != after.Bindings[0] {
		test.Fatal("renewed policy changed its pin or target")
	}
	cluster.ClearActions()
	if err := runtime.publishNodeAuthorization(ctx, slot); err != nil || len(cluster.Actions()) != 1 ||
		cluster.Actions()[0].GetVerb() != "get" {
		test.Fatal("identical renewal wrote a new Secret", err)
	}
	slot.Artifact.Configuration.ValidUntil = slot.Artifact.Configuration.ValidUntil.Add(-time.Minute)
	if err := runtime.publishNodeAuthorization(ctx, slot); !errors.Is(err, managedssh.ErrGeneration) {
		test.Fatal("stale policy update was not fenced", err)
	}
	slot.Artifact.Configuration.Target.PodUID = "replacement"
	if err := runtime.publishNodeAuthorization(ctx, slot); !errors.Is(err, managedssh.ErrConfiguration) {
		test.Fatal("changed workload was not rejected", err)
	}
}
