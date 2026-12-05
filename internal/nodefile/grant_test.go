package nodefile

import (
	"context"
	"crypto/ed25519"
	"errors"
	"testing"
	"time"
)

func TestSignedGrantRequiresCurrentPolicyAndExactOperation(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	active := true
	policyErr := error(nil)
	target := Target{TenantID: "tenant", AppID: "app", Node: "node", Namespace: "ns", PodUID: "pod", ContainerID: "id", ContainerName: "container"}
	live := target
	req := Request{Operation: Read, Path: "file", Options: Options{ReadMaxBytes: 16}}
	binding := Binding{Target: target, MountID: "workspace", Request: req}
	verifier := GrantVerifier{
		Audience: "node-file.node.internal",
		Key: func(_ context.Context, id string) (ed25519.PublicKey, error) {
			if id != "primary" {
				return nil, ErrUnauthorized
			}
			return pub, nil
		},
		Current: func(context.Context, Binding) (bool, error) { return active, policyErr },
		Live:    func(context.Context, Target, string) (Target, error) { return live, nil },
	}
	now := time.Now().Add(-time.Second)
	credential, err := SignGrant(priv, "primary", verifier.Audience, binding, now, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	authorizer := Authorizer{Node: target.Node, Authority: verifier}
	got, err := authorizer.Authorize(t.Context(), credential, req)
	if err != nil || got.Target != target || got.MountID != binding.MountID || got.GrantID == "" || !got.IssuedAt.Equal(now) {
		t.Fatalf("valid grant did not round-trip: %+v %v", got, err)
	}
	other, err := SignGrant(priv, "primary", verifier.Audience, binding, now, 10*time.Second)
	if err != nil || string(credential) == string(other) {
		t.Fatal("separate grants did not receive separate nonces", err)
	}
	expectDenied := func(name string, a Authorizer, token []byte, request Request) {
		t.Helper()
		if _, err := a.Authorize(t.Context(), token, request); !errors.Is(err, ErrUnauthorized) {
			t.Fatalf("%s: expected refusal, got %v", name, err)
		}
	}
	bad := append([]byte(nil), credential...)
	at := len(bad) - 4
	if bad[at] == 'A' {
		bad[at] = 'B'
	} else {
		bad[at] = 'A'
	}
	expectDenied("modified signature", authorizer, bad, req)
	changed := req
	changed.Options.ReadMaxBytes++
	expectDenied("modified request", authorizer, credential, changed)
	wrong := verifier
	wrong.Audience = "another.node.internal"
	expectDenied("wrong audience", Authorizer{Node: target.Node, Authority: wrong}, credential, req)
	expired, err := SignGrant(priv, "primary", verifier.Audience, binding, now.Add(-time.Minute), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	expectDenied("expired", authorizer, expired, req)
	live.ContainerID = "replacement"
	expectDenied("replaced container", authorizer, credential, req)
	live = target
	active = false
	expectDenied("revoked grant", authorizer, credential, req)
	active, policyErr = true, errors.New("authorization unavailable")
	expectDenied("authority partition", authorizer, credential, req)
}
