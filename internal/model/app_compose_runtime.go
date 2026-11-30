package model

type AppComposeRuntime struct {
	Readiness        *AppExecReadiness         `json:"readiness,omitempty"`
	HealthyServices  []string                  `json:"healthy_services,omitempty"`
	StartupEndpoints []AppStartupTCPDependency `json:"startup_endpoints,omitempty"`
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
	if c.Readiness != nil {
		readiness := *c.Readiness
		readiness.Command = append([]string(nil), readiness.Command...)
		out.Readiness = &readiness
	}
	return &out
}
