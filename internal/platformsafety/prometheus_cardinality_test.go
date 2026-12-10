package platformsafety

import (
	"fugue/internal/testkit"
	"os"
	"strings"
	"testing"
)

func TestProductionPrometheusSurfacesExcludeHighCardinalityIdentity(t *testing.T) {
	t.Parallel()
	worker := readFunctionSource(t, "../../internal/edge/service.go", "func (s *Service) handleMetrics(")
	front := readFunctionSource(t, "../../internal/edgegroupfront/service.go", "func (s *Service) handleMetrics(")
	pipeline := readFunctionSource(t, "../../internal/observability/pipeline.go", "func (p *Pipeline) PrometheusMetrics(")
	prometheus := readTextFile(t, "../../deploy/helm/fugue/templates/observability-prometheus-configmap.yaml")
	alertmanager := readTextFile(t, "../../deploy/helm/fugue/templates/observability-alertmanager-configmap.yaml")
	surfaces := map[string]string{"edge worker exposition": worker, "edge front exposition": front, "telemetry exposition": pipeline, "prometheus rules": prometheus, "alertmanager routing": alertmanager}
	for _, source := range surfaces {
		testkit.NotContainsAny(t, source, "tenant_id", "project_id", "app_id", "edge_id", "edge_group_id", "node_host", "hostname", "path_prefix", "route_kind", "client_country", "client_region", "client_asn", "bundle_version", "decision_id")
	}
	testkit.Require(t, strings.Contains(worker, `component=\"worker\",group=\"%s\",slot=\"%s\",release_epoch=\"%s\",status_class=\"%s\",platform_error_class=\"%s\"`), "edge worker release metric does not expose the exact low-cardinality platform labels")
	clickHouse := readTextFile(t, "../../deploy/helm/fugue/templates/observability-clickhouse-configmap.yaml")
	testkit.ContainsAll(t, clickHouse, "tenant_id", "app_id", "hostname", "path_template", "decision_id", "route_generation")
}

func readFunctionSource(t *testing.T, path, signature string) string {
	t.Helper()
	text := readTextFile(t, path)
	start := strings.Index(text, signature)
	testkit.Requiref(t, start >= 0, "%s does not contain %s", path, signature)
	rest := text[start+len(signature):]
	end := strings.Index(rest, "\n}\n\nfunc ")
	testkit.Requiref(t, end >= 0, "%s function %s is unterminated", path, signature)
	return rest[:end]
}

func readTextFile(t *testing.T, path string) string {
	t.Helper()
	body := testkit.Must(os.ReadFile(path))(t)
	return string(body)
}
