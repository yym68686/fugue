package declarativerelease

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"reflect"
	"sort"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestDirectObservationChart(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm is not installed")
	}
	render := func(extra ...string) ([]byte, error) {
		return exec.CommandContext(t.Context(), helm, append([]string{"template", "metrics-test", "../../deploy/helm/fugue-direct-observation", "--namespace", "test-observability"}, extra...)...).CombinedOutput()
	}
	disabled, err := render()
	if err != nil || len(bytes.TrimSpace(disabled)) != 0 {
		t.Fatalf("default render enabled direct collection: %s: %v", disabled, err)
	}
	fixture := []string{"--set", "enabled=true,relay.port=19443",
		"--set-string", "relay.node=test-etcd,relay.address=100.64.10.10,relay.serverName=relay.fixture.invalid,relay.secret=test-relay-tls",
		"--set-string", "scraper.node=test-scraper,scraper.clientName=scraper.fixture.invalid,scraper.secret=test-scraper-tls,scraper.receiverAddress=10.43.1.9",
		"--set-string", "relay.image=registry.fixture.invalid/fugue/relay@sha256:" + strings.Repeat("1", 64) + ",scraper.image=registry.fixture.invalid/prometheus@sha256:" + strings.Repeat("2", 64)}
	for _, invalid := range []string{
		"relay.address=8.8.8.8", "relay.address=0.0.0.0", "relay.address=127.0.0.1", "relay.address=100.128.10.10", "relay.address=10.0.0.999",
		"relay.port=70000", "relay.port=19443.5", "relay.port=443", "relay.image=registry.fixture.invalid/relay:latest",
		"scraper.node=test-etcd", "scraper.secret=test-relay-tls", "scraper.clientName=*.fixture.invalid", "scraper.receiverAddress=localhost",
		"scraper.receiverAddress=100.64.10.10",
	} {
		t.Run(invalid, func(t *testing.T) {
			out, err := render(append(append([]string(nil), fixture...), "--set-string", invalid)...)
			if err == nil || !bytes.Contains(out, []byte("direct observation")) && !bytes.Contains(out, []byte("bind the relay")) && !bytes.Contains(out, []byte("pinned by digest")) {
				t.Fatalf("unsafe value was not rejected by the chart: %s: %v", out, err)
			}
		})
	}
	out, err := render(fixture...)
	if err != nil {
		t.Fatalf("%s: %v", out, err)
	}
	var config struct {
		Jobs []struct {
			Name        string           `yaml:"job_name"`
			Path        string           `yaml:"metrics_path"`
			TLS         map[string]any   `yaml:"tls_config"`
			Discovery   []map[string]any `yaml:"kubernetes_sd_configs"`
			Static      []map[string]any `yaml:"static_configs"`
			Redirects   *bool            `yaml:"follow_redirects"`
			SampleLimit int              `yaml:"sample_limit"`
			Relabel     []map[string]any `yaml:"metric_relabel_configs"`
		} `yaml:"scrape_configs"`
		RemoteWrite []struct{ URL string } `yaml:"remote_write"`
	}
	deployments := make(map[string]bool)
	dec := yaml.NewDecoder(bytes.NewReader(out))
	for {
		var object struct {
			Kind string
			Data map[string]string
			Spec struct {
				Replicas int
				Template struct {
					Spec struct {
						HostNetwork                  bool              `yaml:"hostNetwork"`
						AutomountServiceAccountToken *bool             `yaml:"automountServiceAccountToken"`
						NodeSelector                 map[string]string `yaml:"nodeSelector"`
						Containers                   []struct {
							Name string
							Args []string
						}
						Volumes []struct {
							HostPath map[string]any `yaml:"hostPath"`
							Secret   struct {
								Name string `yaml:"secretName"`
							}
						}
					}
				}
			}
		}
		if err := dec.Decode(&object); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		switch object.Kind {
		case "ConfigMap":
			if err := yaml.Unmarshal([]byte(object.Data["prometheus.yml"]), &config); err != nil {
				t.Fatal(err)
			}
		case "Deployment":
			pod := object.Spec.Template.Spec
			if object.Spec.Replicas != 1 || len(pod.Containers) != 1 || pod.AutomountServiceAccountToken == nil || *pod.AutomountServiceAccountToken {
				t.Fatalf("direct observation must be single-instance and independent of credentials for the API")
			}
			container := pod.Containers[0]
			deployments[container.Name] = true
			for _, v := range pod.Volumes {
				if v.HostPath != nil || v.Secret.Name != "" && v.Secret.Name != "test-"+container.Name+"-tls" {
					t.Fatalf("unexpected host or peer Secret mount on %s", container.Name)
				}
			}
			switch container.Name {
			case "relay":
				if !pod.HostNetwork || pod.NodeSelector["node-role.kubernetes.io/etcd"] != "true" ||
					pod.NodeSelector["kubernetes.io/hostname"] != "test-etcd" || container.Args[0] != "--listen=100.64.10.10:19443" {
					t.Fatal("relay was not confined to the explicit private address on its etcd node")
				}
			case "scraper":
				if pod.HostNetwork || pod.NodeSelector["kubernetes.io/hostname"] != "test-scraper" ||
					container.Args[0] != "--agent" || container.Args[len(container.Args)-1] != "--web.listen-address=127.0.0.1:9090" {
					t.Fatal("scraper exposes an admin interface or is not an isolated agent")
				}
			}
		default:
			t.Fatalf("unexpected resource kind, including Service, Secret, and RBAC: %s", object.Kind)
		}
	}
	if len(deployments) != 2 || !deployments["relay"] || !deployments["scraper"] ||
		len(config.Jobs) != 2 || config.Jobs[0].Path != "/metrics" || config.Jobs[1].Path != "/host-metrics" ||
		len(config.RemoteWrite) != 1 || config.RemoteWrite[0].URL != "http://10.43.1.9:9090/api/v1/write" {
		t.Fatal("expected two independent static scrapes and one existing private destination")
	}
	for _, job := range config.Jobs {
		if len(job.Discovery) != 0 || len(job.Static) != 1 || job.Redirects == nil || *job.Redirects || job.SampleLimit <= 0 ||
			job.TLS["server_name"] != "relay.fixture.invalid" || job.TLS["min_version"] != "TLS13" ||
			job.TLS["cert_file"] == nil || job.TLS["key_file"] == nil || job.TLS["ca_file"] == nil || job.TLS["insecure_skip_verify"] == true {
			t.Fatalf("scrape job %s lost its static mTLS and resource bounds: %+v", job.Name, job)
		}
	}
	if rules := config.Jobs[0].Relabel; len(rules) != 1 || rules[0]["regex"] != "etcd_.*" || rules[0]["action"] != "keep" {
		t.Fatal("direct etcd must preserve the legacy etcd metric scope")
	}
}

func TestProductionDirectObservationManifestMatchesChart(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm is not installed")
	}
	const release = "../../deploy/releases/direct-observation/"
	out, err := exec.CommandContext(t.Context(), helm, "template", "fugue", "../../deploy/helm/fugue-direct-observation",
		"--namespace", "fugue-system", "-f", release+"values.json").CombinedOutput()
	if err != nil {
		t.Fatalf("render: %v: %s", err, out)
	}
	var rendered []map[string]any
	d := yaml.NewDecoder(bytes.NewReader(out))
	for {
		var item map[string]any
		if err := d.Decode(&item); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		if item["kind"] == "Deployment" && item["metadata"].(map[string]any)["name"] == "fugue-direct-observation-relay" {
			container := item["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)
			container["image"] = "fugue-artifact://direct-observation"
		}
		rendered = append(rendered, item)
	}
	sort.Slice(rendered, func(i, j int) bool {
		a, errA := resourceIdentity(rendered[i])
		b, errB := resourceIdentity(rendered[j])
		if errA != nil || errB != nil {
			t.Fatalf("invalid rendered identities: %v %v", errA, errB)
		}
		return a.key() < b.key()
	})
	manifest, err := os.Open(release + "resources.json")
	if err != nil {
		t.Fatal(err)
	}
	defer manifest.Close()
	set, err := DecodeResourceSet(manifest)
	if err != nil {
		t.Fatal(err)
	}
	want, err := json.Marshal(rendered)
	if err != nil {
		t.Fatal(err)
	}
	got, err := json.Marshal(set.Items)
	if err != nil {
		t.Fatal(err)
	}
	var a, b []any
	if err := json.Unmarshal(want, &a); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(got, &b); err != nil {
		t.Fatal(err)
	}
	if len(a) != 3 || !reflect.DeepEqual(a, b) {
		t.Fatal("the immutable production input no longer matches the chart")
	}
}
