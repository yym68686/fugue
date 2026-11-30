package model

import (
	"fmt"
	"net/netip"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"
)

// AppStartupTCPDependency is an endpoint checked from the application's Pod.
type AppStartupTCPDependency struct {
	Host string `json:"host" yaml:"host"`
	Port int    `json:"port" yaml:"port"`
}

func ValidateAppStartupTCPDependencies(dependencies []AppStartupTCPDependency) error {
	if len(dependencies) > 8 {
		return fmt.Errorf("startup_tcp_dependencies supports at most 8 endpoints")
	}
	for i, dependency := range dependencies {
		ip, ipErr := netip.ParseAddr(dependency.Host)
		validIP := ipErr == nil && ip.Zone() == ""
		hostname := strings.ToLower(strings.TrimSuffix(dependency.Host, "."))
		if !validIP && (strings.HasPrefix(dependency.Host, "-") || len(validation.IsDNS1123Subdomain(hostname)) > 0) {
			return fmt.Errorf("startup_tcp_dependencies[%d].host must be a DNS hostname or IP address", i)
		}
		if dependency.Port < 1 || dependency.Port > 65535 {
			return fmt.Errorf("startup_tcp_dependencies[%d].port must be between 1 and 65535", i)
		}
	}
	return nil
}
