package declarativerelease

import (
	"encoding/json"
	batchv1 "k8s.io/api/batch/v1"
	"os"
	"reflect"
	"strings"
	"testing"

	"fugue/internal/prewarmconfig"
	"fugue/internal/testkit"
)

func TestProductionPhysicalPrewarmOwnsOnlyBoundedPrivateJob(t *testing.T) {
	for _, tc := range []struct {
		component string
		trustFile string
	}{
		{"edge-worker-us-primary-prewarm", "authority-trust-r2.json"},
		{"edge-worker-de-overlap-prewarm", "authority-trust.json"},
	} {
		t.Run(tc.component, func(t *testing.T) {
			assertBoundedProductionPhysicalPrewarm(t, tc.component, tc.trustFile)
		})
	}
}

func assertBoundedProductionPhysicalPrewarm(t *testing.T, component, trustFile string) {
	t.Helper()
	raw, err := os.ReadFile("../../deploy/releases/" + component + "/resources.json")
	var set struct{ Items []batchv1.Job }
	testkit.Require(t, !(err != nil || json.Unmarshal(raw, &set) != nil || len(set.Items) != 1), "expected exactly one Job")
	j := set.Items[0]
	// An API round trip omits zero-valued optional fields. The declarative
	// writer must see its own Job as converged after successful execution,
	// including the read-only flags protecting the source certificates.
	var declared struct{ Items []map[string]any }
	var roundTripped map[string]any
	live, err := json.Marshal(j)
	testkit.Require(t, !(err != nil || json.Unmarshal(live, &roundTripped) != nil || json.Unmarshal(raw, &declared) != nil), "failed Job API round trip", err)
	if path := ResourceDesiredMismatch(declared.Items[0], roundTripped); path != "" {
		t.Fatal("Job diverges after Kubernetes serialization at", path)
	}
	p := j.Spec.Template.Spec
	testkit.Require(t, !(j.Kind != "Job" || j.Spec.ActiveDeadlineSeconds == nil || *j.Spec.ActiveDeadlineSeconds > 240 || j.Spec.BackoffLimit == nil || *j.Spec.BackoffLimit != 0 ||
		j.Spec.Parallelism == nil || *j.Spec.Parallelism != 1 || p.RestartPolicy != "Never" || p.NodeSelector["kubernetes.io/hostname"] == "" ||
		p.AutomountServiceAccountToken == nil || *p.AutomountServiceAccountToken || p.HostNetwork || p.HostPID || len(p.InitContainers) != 0 || len(p.Containers) != 1), "unbounded or publicly exposed prewarm")
	c := p.Containers[0]
	testkit.Require(t, !(p.DNSPolicy != "None" || p.DNSConfig == nil || !reflect.DeepEqual(p.DNSConfig.Nameservers, []string{"127.0.0.1"})), "private prewarm must not use cluster or public DNS")
	var trust struct {
		Generation  string `json:"generation"`
		Authorities []struct {
			Name      string `json:"name"`
			ClusterIP string `json:"clusterIP"`
			GroupID   string `json:"groupID"`
		} `json:"authorities"`
	}
	// An existing Job stays bound to the authority and CA it was released with.
	trustRaw, err := os.ReadFile("../../deploy/environments/production/origin-vip/" + trustFile)
	testkit.Require(t, !(err != nil || json.Unmarshal(trustRaw, &trust) != nil), "expected origin bootstrap declaration", err)
	group := j.Spec.Template.Labels["fugue.io/edge-group-id"]
	name, address := "", ""
	for _, authority := range trust.Authorities {
		if group != "" && authority.GroupID == group {
			testkit.Require(t, name == "", "ambiguous origin bootstrap declaration")
			name, address = authority.Name, authority.ClusterIP
		}
	}
	testkit.Require(t, !(name == "" || address == ""), "expected exact origin bootstrap declaration for the Job group")
	const caPath = "/var/run/secrets/fugue-edge/authority-ca"
	base := "https://" + name + ".fugue-system.svc:8443"
	boot := map[string]string{
		"FUGUE_EDGE_ROUTE_BUNDLE_URL":               base + "/v1/edge/routes",
		"FUGUE_EDGE_CANDIDATE_ROUTE_BUNDLE_URL":     base + "/v1/edge/candidate-routes",
		"FUGUE_EDGE_ROUTE_BUNDLE_BOOTSTRAP_IP":      address,
		"FUGUE_EDGE_ROUTE_BUNDLE_BOOTSTRAP_CA_FILE": caPath + "/ca.crt",
	}
	for _, e := range c.Env {
		if want, ok := boot[e.Name]; ok {
			if e.Value != want || e.ValueFrom != nil {
				t.Fatalf("wrong private bootstrap environment: %s", e.Name)
			}
			delete(boot, e.Name)
		}
	}
	testkit.Require(t, len(boot) == 0, "missing DNS-independent TLS bootstrap")
	hosts, err := prewarmconfig.Parse(j.Spec.Template.Annotations[prewarmconfig.Annotation])
	testkit.Require(t, !(err != nil || len(c.Args) != 1 || strings.Contains(c.Args[0], "FUGUE_EDGE_PRIVATE_PREWARM_HOSTS")), "targets must be typed data, not command input", err)
	for _, h := range hosts {
		testkit.Require(t, !strings.Contains(c.Args[0], h), "executable contains a hostname")
	}
	projected := false
	for _, env := range c.Env {
		if env.Name == "FUGUE_EDGE_PRIVATE_PREWARM_HOSTS" && env.ValueFrom != nil && env.ValueFrom.FieldRef != nil && env.ValueFrom.FieldRef.FieldPath == "metadata.annotations['"+prewarmconfig.Annotation+"']" {
			projected = true
		}
	}
	testkit.Require(t, projected, "private target list projection is missing")
	testkit.Require(t, !(len(c.Ports) != 0 || c.SecurityContext == nil || c.SecurityContext.ReadOnlyRootFilesystem == nil || !*c.SecurityContext.ReadOnlyRootFilesystem || len(c.EnvFrom) != 0), "non-isolated runner")
	mounts := map[string]bool{}
	for _, m := range c.VolumeMounts {
		mounts[m.Name] = m.ReadOnly
	}
	authoritySuffix, ok := strings.CutPrefix(name, "edge-control-")
	testkit.Require(t, !(!ok || authoritySuffix == ""), "missing route authority identity")
	secrets := map[string]string{
		"reader":     "fugue-edge-worker-reader-" + authoritySuffix,
		"verifier":   "fugue-edge-control-signing-" + authoritySuffix,
		"static-tls": "fugue-app-wildcard-tls",
	}
	for _, v := range p.Volumes {
		switch {
		case v.HostPath != nil:
			if !mounts[v.Name] || !(strings.HasSuffix(v.HostPath.Path, "/front") || strings.HasSuffix(v.HostPath.Path, "/caddy-data/caddy/certificates")) {
				t.Fatal("unexpected or writable host mount", v.Name)
			}
		case v.Secret != nil:
			if expected, ok := secrets[v.Name]; !ok || !mounts[v.Name] || v.Secret.SecretName != expected {
				t.Fatal("credential is not bound to the Job's route authority", v.Name)
			}
			delete(secrets, v.Name)
		case v.EmptyDir != nil:
			if v.EmptyDir.SizeLimit == nil || v.EmptyDir.Medium != "Memory" {
				t.Fatal("unbounded scratch", v.Name)
			}
		case v.ConfigMap != nil:
			if v.Name != "authority-ca" || !mounts[v.Name] || v.ConfigMap.Name != name+"-worker-tls-"+trust.Generation ||
				len(v.ConfigMap.Items) != 1 || v.ConfigMap.Items[0].Key != "ca.crt" || v.ConfigMap.Items[0].Path != "ca.crt" {
				t.Fatal("unexpected authority CA projection")
			}
			found := false
			for _, mount := range c.VolumeMounts {
				if mount.Name == v.Name && mount.MountPath == caPath && mount.ReadOnly {
					found = true
				}
			}
			if !found {
				t.Fatal("authority CA projection is not read-only and exact")
			}
		default:
			t.Fatal("unexpected private Job volume", v.Name)
		}
	}
	testkit.Require(t, len(secrets) == 0, "missing route-reader, verifier, or static TLS credential")
}
