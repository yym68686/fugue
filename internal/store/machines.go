package store

import (
	"strings"
	"time"

	"fugue/internal/edgetopology"
	"fugue/internal/model"
	"fugue/internal/nodeplacement"
	"fugue/internal/store/internal/machines"
)

// Registration refreshes identity and liveness. Preserve the administrator's
// receipt only while the effective saved policy and owner remain unchanged.
func normalizeRegisteredMachine(machine, existing *model.Machine) {
	nodeplacement.NormalizeMachine(machine)
	if existing == nil {
		return
	}
	if machine.Policy == existing.Policy && machine.RuntimeID == existing.RuntimeID {
		machine.PolicyReceipt = existing.PolicyReceipt
		return
	}
	machine.PolicyReceipt = model.PolicyReceipt{EditID: model.NewID("policy")}
}

func machineFromRuntime(runtime model.Runtime, existing *model.Machine, now time.Time) model.Machine {
	backfillRuntimeMetadata(&runtime, model.Machine{})
	machine := model.Machine{
		ID:                model.NewID("machine"),
		TenantID:          runtime.TenantID,
		Name:              normalizedMachineName(runtime.MachineName, runtime.Name, runtime.Endpoint),
		Scope:             model.MachineScopeTenantRuntime,
		ConnectionMode:    runtime.ConnectionMode,
		Status:            runtime.Status,
		Endpoint:          strings.TrimSpace(runtime.Endpoint),
		Labels:            cloneMap(runtime.Labels),
		NodeKeyID:         strings.TrimSpace(runtime.NodeKeyID),
		RuntimeID:         runtime.ID,
		RuntimeName:       runtime.Name,
		ClusterNodeName:   strings.TrimSpace(runtime.ClusterNodeName),
		FingerprintPrefix: strings.TrimSpace(runtime.FingerprintPrefix),
		FingerprintHash:   strings.TrimSpace(runtime.FingerprintHash),
		Policy:            nodeplacement.PolicyFromRuntime(runtime, existing),
		CreatedAt:         runtime.CreatedAt,
		UpdatedAt:         now,
	}
	if machine.ConnectionMode == "" {
		machine.ConnectionMode = runtimeConnectionMode(runtime.Type)
	}
	switch {
	case runtime.LastSeenAt != nil:
		t := runtime.LastSeenAt.UTC()
		machine.LastSeenAt = &t
	case runtime.LastHeartbeatAt != nil:
		t := runtime.LastHeartbeatAt.UTC()
		machine.LastSeenAt = &t
	}
	if existing != nil {
		machine.ID = existing.ID
		machines.PreserveEdgeEnrollment(&machine, *existing)
		if !existing.CreatedAt.IsZero() {
			machine.CreatedAt = existing.CreatedAt
		}
		if existing.TenantID != "" && machine.TenantID == "" {
			machine.TenantID = existing.TenantID
		}
	}
	normalizeRegisteredMachine(&machine, existing)
	return machine
}

func buildPlatformMachineRecord(nodeKeyID, nodeName, endpoint string, labels map[string]string, machineName, machineFingerprint string, existing *model.Machine, now time.Time) (model.Machine, error) {
	normalizedNodeName, err := normalizeClusterNodeName(nodeName)
	if err != nil {
		return model.Machine{}, err
	}
	machineName = normalizedMachineName(machineName, normalizedNodeName, endpoint)
	machineFingerprint = normalizedMachineFingerprint(machineFingerprint, machineName, normalizedNodeName, endpoint)

	machine := model.Machine{
		ID:                model.NewID("machine"),
		Name:              machineName,
		Scope:             model.MachineScopePlatformNode,
		ConnectionMode:    model.MachineConnectionModeCluster,
		Status:            model.RuntimeStatusActive,
		Endpoint:          strings.TrimSpace(endpoint),
		Labels:            cloneMap(labels),
		NodeKeyID:         strings.TrimSpace(nodeKeyID),
		ClusterNodeName:   normalizedNodeName,
		FingerprintPrefix: model.SecretPrefix(machineFingerprint),
		FingerprintHash:   model.HashSecret(machineFingerprint),
		Policy:            nodeplacement.SeedPolicyFromLabels(model.MachineScopePlatformNode, labels),
		CreatedAt:         now,
		UpdatedAt:         now,
		LastSeenAt:        &now,
	}
	if existing != nil {
		machine.ID = existing.ID
		if !existing.CreatedAt.IsZero() {
			machine.CreatedAt = existing.CreatedAt
		}
		if machine.NodeKeyID == "" {
			machine.NodeKeyID = strings.TrimSpace(existing.NodeKeyID)
		}
		if machine.Endpoint == "" {
			machine.Endpoint = strings.TrimSpace(existing.Endpoint)
		}
		if nodeplacement.NeedsLegacyPlatformMachinePolicyBackfill(*existing, labels) {
			machine.Policy = nodeplacement.SeedPolicyFromLabels(model.MachineScopePlatformNode, labels)
		} else {
			machine.Policy = nodeplacement.NormalizePolicy(model.MachineScopePlatformNode, existing.Policy)
		}
		machines.PreserveEdgeEnrollment(&machine, *existing)
	}
	normalizeRegisteredMachine(&machine, existing)
	return machine, nil
}

func (s *Store) ListMachines(tenantID string, platformAdmin bool) ([]model.Machine, error) {
	return machines.List(s.db, tenantID, platformAdmin)
}

func (s *Store) ListMachinesByNodeKey(nodeKeyID, tenantID string, platformAdmin bool) ([]model.Machine, error) {
	nodeKeyID = strings.TrimSpace(nodeKeyID)
	if nodeKeyID == "" {
		return nil, ErrInvalidInput
	}
	return machines.ListByNodeKey(s.db, nodeKeyID, tenantID, platformAdmin)
}

func (s *Store) GetMachineByClusterNodeName(name string) (model.Machine, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return model.Machine{}, ErrInvalidInput
	}
	return s.pgGetMachineByClusterNodeName(name)
}

func (s *Store) EnsurePlatformMachineForClusterNode(nodeName, endpoint string, labels map[string]string, machineName, machineFingerprint string) (model.Machine, error) {
	nodeName = strings.TrimSpace(nodeName)
	if nodeName == "" {
		return model.Machine{}, ErrInvalidInput
	}
	return s.pgEnsurePlatformMachineForClusterNode(nodeName, endpoint, labels, machineName, machineFingerprint)
}

func (s *Store) EnsureMachineForRuntime(runtimeID string) (model.Machine, error) {
	runtimeID = strings.TrimSpace(runtimeID)
	if runtimeID == "" {
		return model.Machine{}, ErrInvalidInput
	}
	return s.pgEnsureMachineForRuntime(runtimeID)
}

func (s *Store) SetMachinePolicyByClusterNodeName(name string, policy model.MachinePolicy) (model.Machine, error) {
	return s.setMachinePolicyByClusterNodeName(name, policy, "")
}

// SetMachineEdgePolicyByClusterNodeName records explicit enrollment intent
// together with its role policy. This does not publish serving configuration.
func (s *Store) SetMachineEdgePolicyByClusterNodeName(name string, policy model.MachinePolicy, groupID string) (model.Machine, error) {
	if !policy.AllowEdge || !edgetopology.ValidAuthorityID(groupID) {
		return model.Machine{}, ErrInvalidInput
	}
	return s.setMachinePolicyByClusterNodeName(name, policy, groupID)
}

func (s *Store) SetMachineEdgeEnrollment(name string, policy model.MachinePolicy, enrollment model.EdgeNodeEnrollment) (model.Machine, error) {
	if err := enrollment.Validate(name, enrollment.EdgeGroupID, time.Now().UTC()); err != nil || !policy.AllowEdge {
		return model.Machine{}, ErrInvalidInput
	}
	return s.pgSetMachinePolicyWithEdgeEnrollment(name, policy, enrollment.EdgeGroupID, &enrollment, nil, "")
}

// CompareAndSetMachinePolicy keeps independent role edits from restoring an
// out-of-date permission or changing a replacement machine with the same name.
func (s *Store) CompareAndSetMachinePolicy(before model.Machine, policy model.MachinePolicy, enrollment *model.EdgeNodeEnrollment, placementOperation string) (model.Machine, error) {
	name := strings.TrimSpace(before.ClusterNodeName)
	if name == "" || before.ID == "" {
		return model.Machine{}, ErrInvalidInput
	}
	var group string
	if enrollment != nil {
		group = enrollment.EdgeGroupID
		if !policy.AllowEdge || enrollment.Validate(name, group, time.Now().UTC()) != nil {
			return model.Machine{}, ErrInvalidInput
		}
	}
	return s.pgSetMachinePolicyWithEdgeEnrollment(name, policy, group, enrollment, &before, placementOperation)
}

func (s *Store) setMachinePolicyByClusterNodeName(name string, policy model.MachinePolicy, edgeGroupID string) (model.Machine, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return model.Machine{}, ErrInvalidInput
	}
	return s.pgSetMachinePolicyWithEdgeGroup(name, policy, edgeGroupID)
}

func (s *Store) attachPlatformClusterMachine(key model.NodeKey, nodeName, endpoint string, labels map[string]string, machineName, machineFingerprint string) (model.Machine, error) {
	return s.pgAttachPlatformClusterMachine(key, nodeName, endpoint, labels, machineName, machineFingerprint)
}

func (s *Store) BootstrapClusterAttachment(secret, nodeName, endpoint string, labels map[string]string, machineName, machineFingerprint string) (model.NodeKey, model.Machine, *model.Runtime, error) {
	key, err := s.AuthenticateNodeKey(secret)
	if err != nil {
		return model.NodeKey{}, model.Machine{}, nil, err
	}
	if key.Scope == model.NodeKeyScopePlatformNode {
		machine, err := s.attachPlatformClusterMachine(key, nodeName, endpoint, labels, machineName, machineFingerprint)
		if err != nil {
			return model.NodeKey{}, model.Machine{}, nil, err
		}
		return key, machine, nil, nil
	}
	key, runtimeObj, err := s.BootstrapClusterNode(secret, nodeName, endpoint, labels, machineName, machineFingerprint)
	if err != nil {
		return model.NodeKey{}, model.Machine{}, nil, err
	}
	machine, err := s.EnsureMachineForRuntime(runtimeObj.ID)
	if err != nil {
		return model.NodeKey{}, model.Machine{}, nil, err
	}
	return key, machine, &runtimeObj, nil
}
