package model

import "maps"

type AppComposeRuntime struct {
	Readiness                  *AppExecReadiness         `json:"readiness,omitempty"`
	HealthyServices            []string                  `json:"healthy_services,omitempty"`
	StartupEndpoints           []AppStartupTCPDependency `json:"startup_endpoints,omitempty"`
	GitHubDependencyApps       map[string]string         `json:"github_dependency_apps,omitempty"`
	GitHubTopologyManaged      bool                      `json:"github_topology_managed,omitempty"`
	GitHubCanonicalServiceOnly bool                      `json:"github_canonical_service_only,omitempty"`
}

type AppSourceTopologyPreview struct {
	CommitSHA      string            `json:"commit_sha"`
	Phase          string            `json:"phase"`
	Service        string            `json:"service,omitempty"`
	DependencyApps map[string]string `json:"dependency_apps,omitempty"`
	Message        string            `json:"message,omitempty"`
}

// AppExecReadiness checks serving readiness without restarting the container.
type AppExecReadiness struct {
	Command          []string `json:"command"`
	PeriodSeconds    int      `json:"period_seconds"`
	TimeoutSeconds   int      `json:"timeout_seconds"`
	FailureThreshold int      `json:"failure_threshold"`
}

func (c *AppComposeRuntime) DeepCopy() *AppComposeRuntime {
	if c == nil {
		return nil
	}
	out := *c
	out.HealthyServices = append([]string(nil), c.HealthyServices...)
	out.StartupEndpoints = append([]AppStartupTCPDependency(nil), c.StartupEndpoints...)
	out.GitHubDependencyApps = maps.Clone(c.GitHubDependencyApps)
	if c.Readiness != nil {
		readiness := *c.Readiness
		readiness.Command = append([]string(nil), readiness.Command...)
		out.Readiness = &readiness
	}
	return &out
}
