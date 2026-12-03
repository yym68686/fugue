package operationread

import "fugue/internal/model"

// SnapshotSpec detaches a stored app specification, applies defaults,
// and strips process-injected values before operation payloads are persisted.
func SnapshotSpec(in *model.AppSpec) *model.AppSpec {
	if in == nil {
		return nil
	}
	spec, _ := model.StripFugueInjectedAppEnvFromSpec(*in)
	in = &spec
	out := *in
	if in.CPURequestTemplateMilliCores != nil {
		cpu := *in.CPURequestTemplateMilliCores
		out.CPURequestTemplateMilliCores = &cpu
	}
	if in.MemoryRequestTemplateMebibytes != nil {
		memory := *in.MemoryRequestTemplateMebibytes
		out.MemoryRequestTemplateMebibytes = &memory
	}
	if in.MemoryLimitTemplateMebibytes != nil {
		memory := *in.MemoryLimitTemplateMebibytes
		out.MemoryLimitTemplateMebibytes = &memory
	}
	if len(in.Command) > 0 {
		out.Command = append([]string(nil), in.Command...)
	}
	if len(in.Args) > 0 {
		out.Args = append([]string(nil), in.Args...)
	}
	if len(in.Ports) > 0 {
		out.Ports = append([]int(nil), in.Ports...)
	}
	out.StartupTCPDependencies = append([]model.AppStartupTCPDependency(nil), in.StartupTCPDependencies...)
	out.ComposeRuntime = in.ComposeRuntime.DeepCopy()
	out.Env = cloneMap(in.Env)
	out.GeneratedEnv = cloneAppGeneratedEnv(in.GeneratedEnv)
	if len(in.Files) > 0 {
		out.Files = append([]model.AppFile(nil), in.Files...)
	}
	if in.Workspace != nil {
		workspace := *in.Workspace
		out.Workspace = &workspace
	}
	if in.NetworkPolicy != nil {
		out.NetworkPolicy = cloneAppNetworkPolicy(in.NetworkPolicy)
	}
	if in.SSH != nil {
		ssh := *in.SSH
		ssh.AuthorizedKeyIDs = append([]string(nil), in.SSH.AuthorizedKeyIDs...)
		ssh.AuthorizedKeys = append([]string(nil), in.SSH.AuthorizedKeys...)
		out.SSH = &ssh
	}
	if in.PersistentStorage != nil {
		storage := *in.PersistentStorage
		if len(in.PersistentStorage.Mounts) > 0 {
			storage.Mounts = append([]model.AppPersistentStorageMount(nil), in.PersistentStorage.Mounts...)
		}
		out.PersistentStorage = &storage
	}
	if in.VolumeReplication != nil {
		replication := *in.VolumeReplication
		out.VolumeReplication = &replication
	}
	if in.Failover != nil {
		failover := *in.Failover
		out.Failover = &failover
	}
	out.NodeLoss = model.CloneAppNodeLossPolicy(in.NodeLoss)
	out.Continuity = model.CloneAppContinuityPolicy(in.Continuity)
	if in.Resources != nil {
		resources := *in.Resources
		out.Resources = &resources
	}
	if in.RightSizing != nil {
		rightSizing := *in.RightSizing
		out.RightSizing = &rightSizing
	}
	if in.Postgres != nil {
		out.Postgres = model.CloneAppPostgresSpec(in.Postgres)
	}
	model.ApplyAppSpecDefaults(&out)
	return &out
}

func cloneAppNetworkPolicy(in *model.AppNetworkPolicySpec) *model.AppNetworkPolicySpec {
	if in == nil {
		return nil
	}
	out := *in
	if in.Egress != nil {
		egress := *in.Egress
		egress.AllowApps = cloneAppNetworkPolicyPeers(in.Egress.AllowApps)
		out.Egress = &egress
	}
	if in.Ingress != nil {
		ingress := *in.Ingress
		ingress.AllowApps = cloneAppNetworkPolicyPeers(in.Ingress.AllowApps)
		out.Ingress = &ingress
	}
	return &out
}

func cloneAppNetworkPolicyPeers(in []model.AppNetworkPolicyAppPeer) []model.AppNetworkPolicyAppPeer {
	if len(in) == 0 {
		return nil
	}
	out := make([]model.AppNetworkPolicyAppPeer, len(in))
	for index, peer := range in {
		out[index] = peer
		if len(peer.Ports) > 0 {
			out[index].Ports = append([]int(nil), peer.Ports...)
		}
	}
	return out
}

func cloneAppGeneratedEnv(in map[string]model.AppGeneratedEnvSpec) map[string]model.AppGeneratedEnvSpec {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]model.AppGeneratedEnvSpec, len(in))
	for key, spec := range in {
		out[key] = spec
	}
	return out
}

func cloneMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}
