package nodeattachment

import (
	"context"
	"errors"
	"testing"
	"time"

	"fugue/internal/model"
	storecontract "fugue/internal/store/contract"
)

type attachmentStoreFunc func(string, string, string, map[string]string, string, string) (model.NodeKey, model.Machine, *model.Runtime, error)

func (f attachmentStoreFunc) BootstrapClusterAttachment(secret, name, endpoint string, labels map[string]string, machineName, fingerprint string) (model.NodeKey, model.Machine, *model.Runtime, error) {
	return f(secret, name, endpoint, labels, machineName, fingerprint)
}

func TestBootstrapBindsTokenToAttachedIdentity(t *testing.T) {
	request := Request{NodeKey: " key ", NodeName: " node ", Endpoint: " endpoint ", MachineName: "machine", MachineFingerprint: "fingerprint", Labels: map[string]string{"region": "local"}}
	config := Config{ServerURL: "primary", ServerFallbacks: []string{"fallback"}, CAHash: "hash", TokenTTL: time.Minute}
	state := attachmentStoreFunc(func(key, name, endpoint string, labels map[string]string, machineName, fingerprint string) (model.NodeKey, model.Machine, *model.Runtime, error) {
		if key != "key" || name != "node" || endpoint != "endpoint" || labels["region"] != "local" || machineName != "machine" || fingerprint != "fingerprint" {
			t.Fatal("attachment received different identity inputs")
		}
		return model.NodeKey{ID: "key-id"}, model.Machine{ID: "machine-id", ClusterNodeName: "existing-node"}, &model.Runtime{ID: "runtime-id"}, nil
	})
	issue := func(ctx context.Context, keyID, runtimeID, hash string, ttl time.Duration) (string, string, error) {
		if ctx != t.Context() || keyID != "key-id" || runtimeID != "runtime-id" || hash != "hash" || ttl != time.Minute {
			t.Fatal("bootstrap token received a different attachment identity")
		}
		return "token", "token-id", nil
	}
	key, machine, runtime, plan, err := Bootstrap(t.Context(), request, config, state, issue)
	if err != nil || key.ID != "key-id" || machine.ID != "machine-id" || runtime.ID != "runtime-id" || plan.NodeName != "existing-node" || plan.RuntimeID != "runtime-id" || plan.Token != "token" || plan.BootstrapTokenID != "token-id" || plan.ServerURL != "primary" {
		t.Fatalf("attachment result lost its identity: %v", err)
	}
	plan.ServerFallbacks[0] = "changed"
	if config.ServerFallbacks[0] != "fallback" {
		t.Fatal("response mutated the configured fallback")
	}
}

func TestBootstrapNeverIssuesTokenForRejectedAttachment(t *testing.T) {
	denied := errors.New("attachment rejected")
	state := attachmentStoreFunc(func(string, string, string, map[string]string, string, string) (model.NodeKey, model.Machine, *model.Runtime, error) {
		return model.NodeKey{}, model.Machine{}, nil, denied
	})
	issue := func(context.Context, string, string, string, time.Duration) (string, string, error) {
		t.Fatal("issued a token for a rejected attachment")
		return "", "", nil
	}
	_, _, _, _, err := Bootstrap(t.Context(), Request{}, Config{}, nil, issue)
	if !errors.Is(err, storecontract.ErrInvalidInput) {
		t.Fatalf("empty key returned %v", err)
	}
	_, _, _, _, err = Bootstrap(t.Context(), Request{NodeKey: "key"}, Config{}, state, issue)
	if !errors.Is(err, denied) {
		t.Fatalf("rejected authentication returned %v", err)
	}
}
