package nodeattachment

import (
	"context"
	"errors"
	"testing"
	"time"

	"fugue/internal/model"
	storecontract "fugue/internal/store/contract"
	"fugue/internal/testkit"
)

type attachmentStoreFunc func(string, string, string, map[string]string, string, string) (model.NodeKey, model.Machine, *model.Runtime, error)

func (f attachmentStoreFunc) BootstrapClusterAttachment(secret, name, endpoint string, labels map[string]string, machineName, fingerprint string) (model.NodeKey, model.Machine, *model.Runtime, error) {
	return f(secret, name, endpoint, labels, machineName, fingerprint)
}

func TestBootstrapBindsTokenToAttachedIdentity(t *testing.T) {
	request := Request{NodeKey: " key ", NodeName: " node ", Endpoint: " endpoint ", MachineName: "machine", MachineFingerprint: "fingerprint", Labels: map[string]string{"region": "local"}}
	config := Config{ServerURL: "primary", ServerFallbacks: []string{"fallback"}, CAHash: "hash", TokenTTL: time.Minute}
	state := attachmentStoreFunc(func(key, name, endpoint string, labels map[string]string, machineName, fingerprint string) (model.NodeKey, model.Machine, *model.Runtime, error) {
		testkit.Require(t, !(key != "key" || name != "node" || endpoint != "endpoint" || labels["region"] != "local" || machineName != "machine" || fingerprint != "fingerprint"), "attachment received different identity inputs")
		return model.NodeKey{ID: "key-id"}, model.Machine{ID: "machine-id", ClusterNodeName: "existing-node"}, &model.Runtime{ID: "runtime-id"}, nil
	})
	issue := func(ctx context.Context, keyID, runtimeID, hash string, ttl time.Duration) (string, string, error) {
		testkit.Require(t, !(ctx != t.Context() || keyID != "key-id" || runtimeID != "runtime-id" || hash != "hash" || ttl != time.Minute), "bootstrap token received a different attachment identity")
		return "token", "token-id", nil
	}
	key, machine, runtime, plan, err := Bootstrap(t.Context(), request, config, state, issue)
	testkit.Requiref(t, !(err != nil || key.ID != "key-id" || machine.ID != "machine-id" || runtime.ID != "runtime-id" || plan.NodeName != "existing-node" || plan.RuntimeID != "runtime-id" || plan.Token != "token" || plan.BootstrapTokenID != "token-id" || plan.ServerURL != "primary"), "attachment result lost its identity: %v", err)
	plan.ServerFallbacks[0] = "changed"
	testkit.Require(t, config.ServerFallbacks[0] == "fallback", "response mutated the configured fallback")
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
	testkit.Requiref(t, errors.Is(err, storecontract.ErrInvalidInput), "empty key returned %v", err)
	_, _, _, _, err = Bootstrap(t.Context(), Request{NodeKey: "key"}, Config{}, state, issue)
	testkit.Requiref(t, errors.Is(err, denied), "rejected authentication returned %v", err)
}
