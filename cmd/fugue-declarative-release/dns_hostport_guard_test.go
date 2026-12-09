package main

import "testing"
import "fugue/internal/testkit"

func TestLegacyDNSPortCannotCompeteWithIndependentPublicTransport(t *testing.T) {
	for _, address := range []string{"", "0.0.0.0", "::", "192.0.2.1", "192.0.2.2"} {
		for _, hostNetwork := range []bool{false, true} {
			port := map[string]any{"containerPort": 53, "hostIP": address}
			if !hostNetwork {
				port["hostPort"] = 53
			}
			template := map[string]any{"spec": map[string]any{"hostNetwork": hostNetwork, "containers": []any{map[string]any{"ports": []any{port}}}}}
			service := map[string]any{"spec": map[string]any{"externalIPs": []any{"192.0.2.1"}, "ports": []any{map[string]any{"port": 53}}}}
			testkit.Require(t, dnsHostClaimOverlapsService(dnsHostPortClaims(template), service) == (address != "192.0.2.2"), "legacy DNS overlap was not rejected", address, hostNetwork)
			delete(mapField(service, "spec"), "externalIPs")
			testkit.Require(t, !dnsHostClaimOverlapsService(dnsHostPortClaims(template), service), "internal DNS Service was treated as a public claim")
		}
	}
}
