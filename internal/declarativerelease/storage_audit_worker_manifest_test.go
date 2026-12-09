package declarativerelease

import (
	"bytes"
	"encoding/json"
	"fugue/internal/testkit"
	"os"
	"strings"
	"testing"
)

func TestStorageAuditWorkerManifestDoesNotInheritAPIPrivileges(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/releases/storage-audit-worker/resources.json")
	mustNoErr(t, err)
	set, err := DecodeResourceSet(bytes.NewReader(raw))
	mustNoErr(t, err)
	testkit.Require(t, !(len(set.Items) != 1 || set.Items[0]["kind"] != "Deployment"), "storage audit deploy must not install additional resources or privileges")
	template := apiTLSObject(t, apiTLSObject(t, set.Items[0], "spec"), "template")
	pod := apiTLSObject(t, template, "spec")
	testkit.Require(t, !(pod["automountServiceAccountToken"] != false || pod["serviceAccountName"] != nil || pod["volumes"] != nil || pod["hostNetwork"] != nil), "storage audit may not mount API secrets, a token or the host network")
	containers := apiTLSArray(t, pod, "containers")
	testkit.Require(t, len(containers) == 1, "unexpected storage audit sidecars")
	container := apiTLSNamedObject(t, containers, "name", "storage-audit-worker")
	env := apiTLSArray(t, container, "env")
	testkit.Requiref(t, !(len(env) != 2 || container["envFrom"] != nil || container["volumeMounts"] != nil), "storage audit uses a broader credential surface than declared: %#v", env)
	dsn := apiTLSNamedObject(t, env, "name", "FUGUE_STORAGE_AUDIT_DATABASE_URL")
	key := apiTLSObject(t, apiTLSObject(t, dsn, "valueFrom"), "secretKeyRef")
	testkit.Require(t, !(stringField(key, "name") != "fugue-storage-audit-worker-database" || stringField(key, "key") != "database-url"), "storage audit must not reuse the API database credential")
	sec := apiTLSObject(t, container, "securityContext")
	testkit.Require(t, !(sec["allowPrivilegeEscalation"] != false || sec["readOnlyRootFilesystem"] != true), "storage audit must be non-privileged with a read-only root")

	raw, err = os.ReadFile("../../deploy/environments/production/observability/scrape-policy.json")
	mustNoErr(t, err)
	var policy struct {
		Jobs []struct {
			Job    string `json:"job_name"`
			Path   string `json:"metrics_path"`
			Labels []struct {
				Action string `json:"action"`
				Regex  string `json:"regex"`
				Target string `json:"target_label"`
			} `json:"relabel_configs"`
		} `json:"additionalScrapeConfigs"`
	}
	testkit.NoErr(t, json.Unmarshal(raw, &policy))
	count := 0
	for _, job := range policy.Jobs {
		if job.Job != "fugue-storage-audit-worker" {
			continue
		}
		labels := apiTLSObject(t, apiTLSObject(t, template, "metadata"), "labels")
		port := apiTLSNamedObject(t, apiTLSArray(t, container, "ports"), "name", "metrics")
		expected := strings.Join([]string{stringField(labels, "app.kubernetes.io/name"), stringField(container, "name"), stringField(port, "name"), "Running"}, ";")
		testkit.Require(t, !(job.Path != "/metrics" || len(job.Labels) != 5 || job.Labels[0].Action != "keep" || job.Labels[0].Regex != expected ||
			job.Labels[1].Target != "pod" || job.Labels[2].Target != "pod_uid" || job.Labels[3].Target != "namespace"), "storage audit scrape is not limited to its exact Pod or does not preserve capacity alert labels")
		count++
	}
	testkit.Require(t, count == 1, "expected one separate storage audit metrics source")
}
