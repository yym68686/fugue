package nodeattachment

import (
	"context"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/nodeplacement"
	storecontract "fugue/internal/store/contract"
)

type Plan struct {
	ServerURL        string   `json:"server_url"`
	ServerFallbacks  []string `json:"server_fallback_urls,omitempty"`
	Token            string   `json:"token"`
	BootstrapTokenID string   `json:"bootstrap_token_id,omitempty"`
	NodeName         string   `json:"node_name"`
	NodeLabels       []string `json:"node_labels"`
	NodeTaints       []string `json:"node_taints"`
	RuntimeID        string   `json:"runtime_id"`
	RegistryBase     string   `json:"registry_base,omitempty"`
	RegistryEndpoint string   `json:"registry_endpoint,omitempty"`
	K3SVersion       string   `json:"k3s_version,omitempty"`
	MeshProvider     string   `json:"mesh_provider,omitempty"`
	MeshLoginServer  string   `json:"mesh_login_server,omitempty"`
	MeshAuthKey      string   `json:"mesh_auth_key,omitempty"`
}

// Config contains the connection plan and token issuance settings for an attachment.
type Config struct {
	ServerURL, RegistryBase, RegistryEndpoint, K3SVersion string
	MeshProvider, MeshLoginServer, MeshAuthKey, CAHash    string
	ServerFallbacks                                       []string
	TokenTTL                                              time.Duration
}

type Request struct {
	NodeKey, NodeName, Endpoint, MachineName, MachineFingerprint string
	Labels                                                       map[string]string
}

type AttachmentStore interface {
	BootstrapClusterAttachment(secret, nodeName, endpoint string, labels map[string]string, machineName, machineFingerprint string) (model.NodeKey, model.Machine, *model.Runtime, error)
}

type IssueToken func(ctx context.Context, nodeKeyID, runtimeID, caHash string, ttl time.Duration) (string, string, error)

func Bootstrap(ctx context.Context, req Request, config Config, state AttachmentStore, issueToken IssueToken) (model.NodeKey, model.Machine, *model.Runtime, Plan, error) {
	keyText := strings.TrimSpace(req.NodeKey)
	if keyText == "" {
		return model.NodeKey{}, model.Machine{}, nil, Plan{}, storecontract.ErrInvalidInput
	}
	nodeName := strings.TrimSpace(req.NodeName)
	key, machine, runtime, err := state.BootstrapClusterAttachment(keyText, nodeName, strings.TrimSpace(req.Endpoint), req.Labels, req.MachineName, req.MachineFingerprint)
	if err != nil {
		return model.NodeKey{}, model.Machine{}, nil, Plan{}, err
	}
	runtimeID := ""
	if runtime != nil {
		runtimeID = runtime.ID
	}
	token, bootstrapTokenID, err := issueToken(ctx, key.ID, runtimeID, config.CAHash, config.TokenTTL)
	if err != nil {
		return model.NodeKey{}, model.Machine{}, nil, Plan{}, err
	}
	join := Plan{
		ServerURL:        config.ServerURL,
		ServerFallbacks:  append([]string(nil), config.ServerFallbacks...),
		Token:            token,
		BootstrapTokenID: bootstrapTokenID,
		NodeName:         firstNonEmpty(machine.ClusterNodeName, nodeName),
		NodeLabels:       nodeplacement.JoinLabels(machine, runtime),
		RuntimeID:        runtimeID,
		RegistryBase:     config.RegistryBase,
		RegistryEndpoint: config.RegistryEndpoint,
		K3SVersion:       config.K3SVersion,
		MeshProvider:     config.MeshProvider,
		MeshLoginServer:  config.MeshLoginServer,
		MeshAuthKey:      config.MeshAuthKey,
	}
	if runtime != nil {
		join.NodeTaints = nodeplacement.JoinTaints(machine, runtime)
		if join.NodeName == "" {
			join.NodeName = firstNonEmpty(runtime.ClusterNodeName, runtime.Name, nodeName)
		}
	} else {
		join.NodeTaints = nodeplacement.MachineTaints(machine)
	}
	return key, machine, runtime, join, nil
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value = strings.TrimSpace(value); value != "" {
			return value
		}
	}
	return ""
}
