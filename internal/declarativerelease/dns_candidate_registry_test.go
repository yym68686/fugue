package declarativerelease

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

// An isolated DNS lane may coexist with the legacy lane before and after
// selection, but cannot share its listener, cache or inventory credential.
func TestProductionDNSCandidateHasIsolatedExecutionAndRelease(t *testing.T) {
	read := func(name string) []byte {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join("../..", name))
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	registry, err := DecodeRegistry(bytes.NewReader(read("deploy/releases/components.json")))
	if err != nil {
		t.Fatal(err)
	}
	edges, err := DecodeEdgeGroupRegistry(bytes.NewReader(read(registry.EdgeGroupRegistryPath)))
	if err != nil {
		t.Fatal(err)
	}
	registry, err = MergeEdgeGroupRegistry(registry, edges)
	if err != nil {
		t.Fatal(err)
	}
	legacySelectors := []map[string]string{}
	for _, group := range edges.Groups {
		resources, err := DecodeResourceSet(bytes.NewReader(read(group.Client.ManifestPath)))
		if err != nil {
			t.Fatal(err)
		}
		for _, resource := range resources.Items {
			if stringField(resource, "kind") != "DaemonSet" {
				continue
			}
			spec, _ := objectField(resource, "spec")
			selector, _ := objectField(spec, "selector")
			legacySelectors = append(legacySelectors, ensureReadStringMap(selector, "matchLabels"))
		}
	}
	cacheOwners := map[string]string{}
	found := 0
	for _, component := range registry.Components {
		manifest, err := MaterializeManifestTemplate(read(component.ManifestPath), component.ManifestVariables)
		if err != nil {
			t.Fatal(err)
		}
		resources, err := DecodeResourceSet(bytes.NewReader(manifest))
		if err != nil {
			t.Fatal(err)
		}
		candidate := component.Artifact.BuildPackage == "./cmd/fugue-dns"
		for _, resource := range resources.Items {
			if stringField(resource, "kind") != "DaemonSet" {
				continue
			}
			spec, _ := objectField(resource, "spec")
			template, _ := objectField(spec, "template")
			podSpec, _ := objectField(template, "spec")
			containers, _ := podSpec["containers"].([]any)
			for _, raw := range containers {
				container, _ := raw.(map[string]any)
				if stringField(container, "name") != "dns" {
					continue
				}
				if candidate {
					found++
					if component.Workload.RolloutMode != "rolling" || podSpec["hostNetwork"] == true {
						t.Fatal("candidate can replace the live listener or couples unrelated executors", component.ID)
					}
					strategy, _ := objectField(spec, "updateStrategy")
					rolling, _ := objectField(strategy, "rollingUpdate")
					surge, surgeOK := integerField(rolling["maxSurge"])
					unavailable, unavailableOK := integerField(rolling["maxUnavailable"])
					if !surgeOK || surge != 0 || !unavailableOK || unavailable != 1 {
						t.Fatal("candidate must serialize replacement to preserve its single cache writer", component.ID)
					}
					readiness, _ := objectField(container, "readinessProbe")
					get, _ := objectField(readiness, "httpGet")
					if stringField(get, "path") != "/readyz" {
						t.Fatal("one record failure can remove the whole DNS transport backend", component.ID)
					}
					completeHealth := false
					for _, health := range component.Health {
						completeHealth = completeHealth || health.Type == "pod-http" && health.Path == "/healthz" && health.Expected == `"healthy":true`
					}
					if !completeHealth {
						t.Fatal("listener readiness replaced complete release health", component.ID)
					}
					ports, _ := container["ports"].([]any)
					for _, raw := range ports {
						port, _ := raw.(map[string]any)
						if _, exists := port["hostPort"]; exists {
							t.Fatal("candidate claims a node listener", component.ID)
						}
					}
					metadata, _ := objectField(template, "metadata")
					labels := ensureReadStringMap(metadata, "labels")
					verifyDNSCandidateDiagnosticBoundary(t, component, resources, podSpec, containers, labels)
					for _, selector := range legacySelectors {
						matches := true
						for key, value := range selector {
							matches = matches && labels[key] == value
						}
						if matches {
							t.Fatal("independent slot overlaps a legacy workload selector", component.ID)
						}
					}
					env, _ := container["env"].([]any)
					hasIdentity := false
					for _, raw := range env {
						entry, _ := raw.(map[string]any)
						switch stringField(entry, "name") {
						case "FUGUE_DNS_TOKEN", "FUGUE_EDGE_TOKEN":
							t.Fatal("candidate can overwrite selected legacy inventory", component.ID)
						case "FUGUE_DNS_PLATFORM_TOKEN_FILE":
							hasIdentity = stringField(entry, "value") != ""
						}
					}
					if !hasIdentity {
						t.Fatal("candidate lacks explicit inventory identity", component.ID)
					}
					plan, err := BuildPlan(registry, testSHA1, testSHA2, []string{"internal/dnsserver/service.go", component.IntentPath, component.ManifestPath, component.Artifact.Dockerfile})
					if err != nil || len(plan.Releases) != 1 || plan.Releases[0].ComponentID != component.ID {
						t.Fatal("candidate code change activates another runtime lane", err)
					}
				}
				volumes, _ := podSpec["volumes"].([]any)
				for _, raw := range volumes {
					volume, _ := raw.(map[string]any)
					if stringField(volume, "name") != "dns-cache" {
						continue
					}
					host, _ := objectField(volume, "hostPath")
					path := stringField(host, "path")
					// Existing country lanes may use the same path on disjoint
					// nodes; every isolated candidate requires its own path.
					if owner, exists := cacheOwners[path]; exists && (candidate || owner == "candidate") {
						t.Fatal("overlapping DNS slots share durable state", path)
					}
					if candidate {
						if path == "" {
							t.Fatal("candidate has no durable cache")
						}
						cacheOwners[path] = "candidate"
					} else {
						cacheOwners[path] = component.ID
					}
				}
			}
		}
	}
	if found == 0 {
		t.Fatal("no independently releasable DNS candidate")
	}
}

func verifyDNSCandidateDiagnosticBoundary(t *testing.T, component Component, resources ResourceSet, podSpec map[string]any, containers []any, labels map[string]string) {
	t.Helper()
	account, policy := 0, 0
	for _, item := range resources.Items {
		identity, err := resourceIdentity(item)
		if err != nil {
			t.Fatal(err)
		}
		switch identity.Kind {
		case "DaemonSet":
			if identity.Name != component.Workload.Name || identity.Namespace != component.Workload.Namespace {
				t.Fatal("candidate may roll only its declared workload", component.ID)
			}
		case "ServiceAccount":
			account++
			if identity.Name != stringField(podSpec, "serviceAccountName") || identity.Namespace != component.Workload.Namespace ||
				item["automountServiceAccountToken"] != false || podSpec["automountServiceAccountToken"] != false {
				t.Fatal("candidate must use its own account without ambient credentials", component.ID)
			}
		case "NetworkPolicy":
			policy++
			spec, _ := objectField(item, "spec")
			selector, _ := objectField(spec, "podSelector")
			match := ensureReadStringMap(selector, "matchLabels")
			if identity.Name != component.Workload.Name+"-asn-observation" || identity.Namespace != component.Workload.Namespace ||
				len(selector) != 1 || len(match) == 0 || match["app.kubernetes.io/component"] == "" {
				t.Fatal("unexpected candidate diagnostic policy", component.ID)
			}
			for key, val := range match {
				if labels[key] != val {
					t.Fatal("diagnostic policy does not select its candidate", component.ID)
				}
			}
		default:
			t.Fatal("candidate changes unrelated resources", component.ID, identity.Kind)
		}
	}
	if account != 1 || policy > 1 || len(resources.Items) != 2+policy || len(containers) != 1+policy {
		t.Fatal("candidate couples unrelated executors or resources", component.ID)
	}
	if policy == 0 {
		return
	}
	renewer := apiTLSNamedObject(t, containers, "name", "diagnostic-renewer")
	security, _ := objectField(renewer, "securityContext")
	if len(apiTLSArray(t, renewer, "volumeMounts")) != 3 ||
		renewer["ports"] != nil || renewer["envFrom"] != nil || renewer["volumeDevices"] != nil ||
		security["allowPrivilegeEscalation"] != false || security["readOnlyRootFilesystem"] != true ||
		security["runAsNonRoot"] != true || security["privileged"] == true {
		t.Fatal("diagnostic renewer must not open listeners or acquire workload privileges", component.ID)
	}
	for _, name := range []string{"passive-asn-bundle", "passive-asn-trust", "passive-asn-enrollment"} {
		apiTLSNamedObject(t, apiTLSArray(t, renewer, "volumeMounts"), "name", name)
	}
	for _, raw := range apiTLSArray(t, renewer, "env") {
		env, _ := raw.(map[string]any)
		field, _ := objectField(env, "valueFrom")
		ref, _ := objectField(field, "fieldRef")
		if len(env) != 2 || len(field) != 1 || (stringField(ref, "fieldPath") != "metadata.namespace" && stringField(ref, "fieldPath") != "metadata.uid") {
			t.Fatal("diagnostic renewer must not inherit service environment credentials", component.ID)
		}
	}
}
