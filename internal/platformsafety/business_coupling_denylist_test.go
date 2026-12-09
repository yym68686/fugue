package platformsafety

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"fugue/internal/prewarmconfig"
	"fugue/internal/testkit"
)

func TestTrackedPlatformSourcesContainNoBusinessCoupling(t *testing.T) {
	t.Parallel()
	root := filepath.Clean("../..")
	command := exec.Command("git", "ls-files", "-z")
	command.Dir = root
	output, err := command.Output()
	testkit.NoErr(t, err)
	zeroApp := strings.Join([]string{"0", "-", "0"}, "")
	legacyResponsePath := "/v1/" + strings.Join([]string{"res", "ponses"}, "")
	legacySynthetic := strings.Join([]string{"responses", "synthetic"}, "_")
	terms := []string{
		zeroApp + ".pro",
		"api." + zeroApp + ".pro",
		strings.Join([]string{"uni", "api"}, "-"),
		legacyResponsePath,
		legacySynthetic,
		strings.Join([]string{"gpt", "5.6", "sol"}, "-"),
		strings.Join([]string{"gpt", "5.4", "mini"}, "-"),
		strings.Join([]string{"Reply", "with", "exactly", "ok."}, " "),
		strings.Join([]string{"0652", "cb2"}, ""),
	}
	for _, rawPath := range strings.Split(strings.TrimSuffix(string(output), "\x00"), "\x00") {
		if rawPath == "" {
			continue
		}
		body, err := os.ReadFile(filepath.Join(root, rawPath))
		testkit.NoErr(t, err)
		text := strings.ToLower(string(businessCouplingSource(rawPath, body)))
		for _, term := range terms {
			for _, variant := range businessCouplingVariants(term) {
				testkit.Requiref(t, !strings.Contains(text, strings.ToLower(variant)), "tracked source %s contains forbidden business coupling variant for %q", rawPath, term)
			}
		}
		testkit.NoErr(t, rejectBusinessAppToken(rawPath, text, zeroApp))
	}
}

// Exact constraint transitions must carry the actual hostname in configuration
// data. Exempt only that typed value, never an entire file or configuration tree:
// executable fields, comments, unknown schema and adjacent strings stay scanned.
func businessCouplingSource(path string, body []byte) []byte {
	if path == "deploy/releases/edge-worker-us-primary-prewarm/resources.json" {
		// Preserve the complete resource tree in the scan. Only the validated
		// hostname data on the exact bounded Job is operator configuration.
		var set map[string]any
		if json.Unmarshal(body, &set) != nil || set["kind"] != "ComponentResourceSet" || set["apiVersion"] != "release.fugue.dev/v2" {
			return body
		}
		items, _ := set["items"].([]any)
		if len(items) != 1 {
			return body
		}
		job, _ := items[0].(map[string]any)
		meta, _ := job["metadata"].(map[string]any)
		if job["apiVersion"] != "batch/v1" || job["kind"] != "Job" || meta["name"] != "fugue-edge-worker-us-primary-prewarm" {
			return body
		}
		spec, _ := job["spec"].(map[string]any)
		tmpl, _ := spec["template"].(map[string]any)
		templateMeta, _ := tmpl["metadata"].(map[string]any)
		annotations, _ := templateMeta["annotations"].(map[string]any)
		value, _ := annotations[prewarmconfig.Annotation].(string)
		if _, err := prewarmconfig.Parse(value); err != nil {
			return body
		}
		encoded, _ := json.Marshal(value)
		if bytes.Count(body, encoded) != 1 {
			return body
		}
		return bytes.Replace(body, encoded, []byte(`"configuration-hostnames"`), 1)
	}
	if path == "deploy/environments/production/tls-issuance/policy.json" {
		var declaration map[string]json.RawMessage
		var domains []map[string]json.RawMessage
		if json.Unmarshal(body, &declaration) != nil || string(declaration["schema"]) != `"fugue.tls-issuance-policy/v1"` || json.Unmarshal(declaration["domains"], &domains) != nil {
			return body
		}
		for _, domain := range domains {
			for _, field := range []string{"hostname", "dns_zone"} {
				if _, exists := domain[field]; !exists {
					continue
				}
				var hostname string
				if json.Unmarshal(domain[field], &hostname) != nil || hostname == "" {
					return body
				}
				domain[field] = json.RawMessage(`"configuration-hostname"`)
			}
		}
		declaration["domains"], _ = json.Marshal(domains)
		out, err := json.Marshal(declaration)
		if err != nil {
			return body
		}
		return out
	}
	if path == "deploy/environments/production/platform-wildcard/renewal.json" {
		return wildcardProbeHostnameSource(body)
	}
	const offlineDirectory = "deploy/environments/production/edge-offline/"
	if strings.HasPrefix(path, offlineDirectory) && !strings.Contains(strings.TrimPrefix(path, offlineDirectory), "/") && strings.HasSuffix(path, ".json") {
		return orderedProjectionHostnameSource(body, "fugue.edge-offline-reconfiguration/v1")
	}
	const physicalDirectory = "deploy/environments/production/routing-physical-dns/"
	if strings.HasPrefix(path, physicalDirectory) && !strings.Contains(strings.TrimPrefix(path, physicalDirectory), "/") && strings.HasSuffix(path, ".json") {
		return orderedProjectionHostnameSource(body, "fugue.physical-dns-reconfiguration/v1")
	}
	const qualityDirectory = "deploy/environments/production/routing-dynamic-quality/"
	if strings.HasPrefix(path, qualityDirectory) && !strings.Contains(strings.TrimPrefix(path, qualityDirectory), "/") && strings.HasSuffix(path, ".json") {
		return orderedProjectionHostnameSource(body, "fugue.dynamic-quality-reconfiguration/v1")
	}
	const retirementDirectory = "deploy/environments/production/routing-dns-retirement/"
	if strings.HasPrefix(path, retirementDirectory) && !strings.Contains(strings.TrimPrefix(path, retirementDirectory), "/") && strings.HasSuffix(path, ".json") {
		return retirementHostnameSource(body)
	}
	const directory = "deploy/environments/production/cell-producer-reconfiguration/"
	if !strings.HasPrefix(path, directory) || strings.Contains(strings.TrimPrefix(path, directory), "/") || !strings.HasSuffix(path, ".json") {
		return body
	}
	var declaration map[string]json.RawMessage
	if json.Unmarshal(body, &declaration) != nil {
		return body
	}
	schema := string(declaration["schema"])
	if schema != `"fugue.cell-producer-reconfiguration/v1"` && schema != `"fugue.producer-dependency-refresh/v1"` {
		return body
	}
	var policy, transition map[string]json.RawMessage
	var constraints []map[string]json.RawMessage
	if json.Unmarshal(declaration["policy"], &policy) != nil || json.Unmarshal(policy["route_placement_transition"], &transition) != nil || json.Unmarshal(transition["constraints"], &constraints) != nil {
		return body
	}
	for _, constraint := range constraints {
		var source map[string]json.RawMessage
		var hostname string
		if json.Unmarshal(constraint["source"], &source) != nil || json.Unmarshal(source["hostname"], &hostname) != nil {
			return body
		}
		source["hostname"] = json.RawMessage(`"configuration-hostname"`)
		constraint["source"], _ = json.Marshal(source)
	}
	transition["constraints"], _ = json.Marshal(constraints)
	policy["route_placement_transition"], _ = json.Marshal(transition)
	declaration["policy"], _ = json.Marshal(policy)
	out, err := json.Marshal(declaration)
	if err != nil {
		return body
	}
	return out
}

var (
	wildcardProbeLabel = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)
	wildcardProbePath  = regexp.MustCompile(`^/[a-zA-Z0-9/_-]{0,100}$`)
)

// The wildcard workflow accepts explicit probe destinations, not host-specific
// branches. Keep paths and every other field in the scan. Match the runtime's
// bounded, direct-child hostname rules before exempting only the host values.
func wildcardProbeHostnameSource(body []byte) []byte {
	var declaration map[string]json.RawMessage
	var schema, domain, primary string
	var probes []map[string]json.RawMessage
	if json.Unmarshal(body, &declaration) != nil || json.Unmarshal(declaration["schema"], &schema) != nil ||
		schema != "fugue.platform-wildcard-renewal/v1" || json.Unmarshal(declaration["domain"], &domain) != nil ||
		json.Unmarshal(declaration["probe_host"], &primary) != nil ||
		json.Unmarshal(declaration["additional_probes"], &probes) != nil || len(probes) == 0 || len(probes) > 8 ||
		!strings.Contains(domain, ".") {
		return body
	}
	for _, label := range strings.Split(domain, ".") {
		if !wildcardProbeLabel.MatchString(label) {
			return body
		}
	}
	validProbeHost := func(host string) bool {
		label, suffix, ok := strings.Cut(host, ".")
		return ok && len(host) <= 253 && suffix == domain && wildcardProbeLabel.MatchString(label)
	}
	if !validProbeHost(primary) {
		return body
	}
	seen := map[string]bool{primary: true}
	for _, probe := range probes {
		var host, path string
		if len(probe) != 2 || json.Unmarshal(probe["host"], &host) != nil ||
			json.Unmarshal(probe["path"], &path) != nil || !wildcardProbePath.MatchString(path) ||
			!validProbeHost(host) || seen[host] {
			return body
		}
		seen[host] = true
		probe["host"] = json.RawMessage(`"configuration-hostname"`)
	}
	declaration["additional_probes"], _ = json.Marshal(probes)
	encoded, err := json.Marshal(declaration)
	if err != nil {
		return body
	}
	return encoded
}

func TestWildcardRenewalExceptionOnlyCoversValidatedProbeHosts(t *testing.T) {
	const path = "deploy/environments/production/platform-wildcard/renewal.json"
	const valid = `{"schema":"fugue.platform-wildcard-renewal/v1","domain":"example.test","probe_host":"api.example.test","additional_probes":[{"host":"console.example.test","path":"/console"}],"other":"console.example.test"}`
	masked := string(businessCouplingSource(path, []byte(valid)))
	testkit.Require(t, !(!strings.Contains(masked, `"host":"configuration-hostname","path":"/console"`) ||
		!strings.Contains(masked, `"other":"console.example.test"`)), "wildcard renewal exception must preserve paths and surrounding values")
	for _, invalid := range []string{
		strings.Replace(valid, "fugue.platform-wildcard-renewal/v1", "unknown/v1", 1),
		strings.Replace(valid, `"host":"console.example.test"`, `"host":"console.other.test"`, 1),
		strings.Replace(valid, `"host":"console.example.test"`, `"host":"console.deep.example.test"`, 1),
		strings.Replace(valid, `"host":"console.example.test"`, `"host":"api.example.test"`, 1),
		strings.Replace(valid, `"path":"/console"`, `"path":"/with?query=value"`, 1),
		strings.Replace(valid, `"path":"/console"`, `"path":"/console","command":"console.example.test"`, 1),
	} {
		testkit.Require(t, string(businessCouplingSource(path, []byte(invalid))) == invalid, "invalid wildcard probe declaration escaped the scan")
	}
	testkit.Require(t, string(businessCouplingSource(path+".bak", []byte(valid))) == valid, "wildcard probe exception escaped its declaration")
}

func TestTLSIssuanceExceptionOnlyCoversTypedDomainNames(t *testing.T) {
	const path = "deploy/environments/production/tls-issuance/policy.json"
	const body = `{"schema":"fugue.tls-issuance-policy/v1","domains":[{"hostname":"tenant.example.test","dns_zone":"example.test","command":"branch on tenant.example.test"}]}`
	masked := string(businessCouplingSource(path, []byte(body)))
	testkit.Require(t, !(strings.Count(masked, "configuration-hostname") != 2 || !strings.Contains(masked, "branch on tenant.example.test")), "TLS policy exception hid executable fields")
	for _, other := range []string{"internal/api/tls_issuance.go", path + ".go", strings.Replace(path, "/policy", "/nested/policy", 1)} {
		testkit.Require(t, string(businessCouplingSource(other, []byte(body))) == body, "TLS exception escaped typed declaration")
	}
	unknown := strings.Replace(body, "fugue.tls-issuance-policy/v1", "unknown/v1", 1)
	testkit.Require(t, string(businessCouplingSource(path, []byte(unknown))) == unknown, "unknown TLS schema exempted")
}

func retirementHostnameSource(body []byte) []byte {
	return orderedProjectionHostnameSource(body, "fugue.dns-selector-retirement/v1")
}

func orderedProjectionHostnameSource(body []byte, schema string) []byte {
	var declaration map[string]json.RawMessage
	var declaredSchema string
	if json.Unmarshal(body, &declaration) != nil || json.Unmarshal(declaration["schema"], &declaredSchema) != nil || declaredSchema != schema {
		return body
	}
	var policy, query, projection map[string]json.RawMessage
	var overrides []map[string]json.RawMessage
	if json.Unmarshal(declaration["projection_policy"], &policy) != nil || json.Unmarshal(policy["dns_query_policy"], &query) != nil || json.Unmarshal(query["ordered_projection"], &projection) != nil || json.Unmarshal(projection["overrides"], &overrides) != nil {
		return body
	}
	for _, override := range overrides {
		var hostname string
		if json.Unmarshal(override["hostname"], &hostname) != nil || hostname == "" {
			return body
		}
		override["hostname"] = json.RawMessage(`"configuration-hostname"`)
	}
	projection["overrides"], _ = json.Marshal(overrides)
	query["ordered_projection"], _ = json.Marshal(projection)
	policy["dns_query_policy"], _ = json.Marshal(query)
	declaration["projection_policy"], _ = json.Marshal(policy)
	encoded, err := json.Marshal(declaration)
	if err != nil {
		return body
	}
	return encoded
}

func TestDynamicQualityExceptionOnlyCoversPreservedHostnameConstraints(t *testing.T) {
	const path = "deploy/environments/production/routing-dynamic-quality/universal.json"
	const body = `{"schema":"fugue.dynamic-quality-reconfiguration/v1","projection_policy":{"dns_query_policy":{"ordered_projection":{"overrides":[{"hostname":"tenant.example.test","command":"branch on tenant.example.test"}]},"dynamic_quality":{"mode":"all_dynamic","command":"branch on tenant.example.test"}}}}`
	masked := string(businessCouplingSource(path, []byte(body)))
	testkit.Require(t, !(!strings.Contains(masked, `"hostname":"configuration-hostname"`) || strings.Count(masked, "branch on tenant.example.test") != 2), "typed constraint exception hid executable content")
	for _, other := range []string{"internal/api/routing.go", path + ".go", strings.Replace(path, "/universal", "/nested/universal", 1)} {
		testkit.Require(t, string(businessCouplingSource(other, []byte(body))) == body, "typed constraint exception escaped declaration scope")
	}
	unknown := strings.Replace(body, "fugue.dynamic-quality-reconfiguration/v1", "unknown/v1", 1)
	testkit.Require(t, string(businessCouplingSource(path, []byte(unknown))) == unknown, "unknown schema exempted")
}

func TestOfflineConfigurationExceptionDoesNotHideExecutableFields(t *testing.T) {
	const path = "deploy/environments/production/edge-offline/global.json"
	const body = `{"schema":"fugue.edge-offline-reconfiguration/v1","projection_policy":{"dns_query_policy":{"ordered_projection":{"overrides":[{"hostname":"tenant.example.test","command":"branch on tenant.example.test"}]}},"offline_edges":[{"edge_id":"edge-a","command":"branch on tenant.example.test"}]}}`
	masked := string(businessCouplingSource(path, []byte(body)))
	testkit.Require(t, !(!strings.Contains(masked, `"hostname":"configuration-hostname"`) || strings.Count(masked, "branch on tenant.example.test") != 2), "offline data exemption hid executable content")
	for _, other := range []string{"internal/api/routing.go", path + ".go", strings.Replace(path, "/global", "/nested/global", 1)} {
		testkit.Require(t, string(businessCouplingSource(other, []byte(body))) == body, "offline data exemption escaped its declaration")
	}
	unknown := strings.Replace(body, "fugue.edge-offline-reconfiguration/v1", "unknown/v1", 1)
	testkit.Require(t, string(businessCouplingSource(path, []byte(unknown))) == unknown, "unknown offline schema exempted")
}

func TestPhysicalQualityExceptionOnlyCoversPreservedHostnameConstraints(t *testing.T) {
	const path = "deploy/environments/production/routing-physical-dns/quality-canary.json"
	const body = `{"schema":"fugue.physical-dns-reconfiguration/v1","projection_policy":{"dns_query_policy":{"ordered_projection":{"overrides":[{"hostname":"tenant.example.test","command":"branch on tenant.example.test"}]},"command":"branch on tenant.example.test"}}}`
	masked := string(businessCouplingSource(path, []byte(body)))
	testkit.Require(t, !(!strings.Contains(masked, `"hostname":"configuration-hostname"`) || strings.Count(masked, "branch on tenant.example.test") != 2), "physical configuration exception hid executable content")
	for _, other := range []string{"internal/api/routing.go", path + ".go", strings.Replace(path, "/quality-canary", "/nested/quality-canary", 1)} {
		testkit.Require(t, string(businessCouplingSource(other, []byte(body))) == body, "physical configuration exception escaped declaration scope")
	}
	unknown := strings.Replace(body, "fugue.physical-dns-reconfiguration/v1", "unknown/v1", 1)
	testkit.Require(t, string(businessCouplingSource(path, []byte(unknown))) == unknown, "unknown physical configuration schema exempted")
}

func TestRetirementConfigExceptionOnlyCoversTypedHostnameValues(t *testing.T) {
	const path = "deploy/environments/production/routing-dns-retirement/physical-order.json"
	const body = `{"schema":"fugue.dns-selector-retirement/v1","projection_policy":{"dns_query_policy":{"ordered_projection":{"overrides":[{"hostname":"tenant.example.test","command":"branch on tenant.example.test"}]}}}}`
	masked := string(businessCouplingSource(path, []byte(body)))
	testkit.Require(t, !(!strings.Contains(masked, `"hostname":"configuration-hostname"`) || !strings.Contains(masked, `"command":"branch on tenant.example.test"`)), "retirement exception hid executable data")
	for _, other := range []string{"internal/api/routing.go", path + ".go", strings.Replace(path, "/physical-order", "/nested/physical-order", 1)} {
		testkit.Require(t, string(businessCouplingSource(other, []byte(body))) == body, "exception escaped typed declaration")
	}
	unknown := strings.Replace(body, "fugue.dns-selector-retirement/v1", "unknown/v1", 1)
	testkit.Require(t, string(businessCouplingSource(path, []byte(unknown))) == unknown, "unknown schema exempted")
}

func TestBusinessCouplingConfigExceptionOnlyCoversHostnameData(t *testing.T) {
	const path = "deploy/environments/production/cell-producer-reconfiguration/cell-example.json"
	const hostname = "tenant.example.test"
	const body = `{"schema":"fugue.cell-producer-reconfiguration/v1","policy":{"route_placement_transition":{"constraints":[{"source":{"hostname":"` + hostname + `","command":"branch on tenant.example.test"}}]}}}`
	masked := string(businessCouplingSource(path, []byte(body)))
	testkit.Require(t, !(!strings.Contains(masked, `"hostname":"configuration-hostname"`) || !strings.Contains(masked, `"command":"branch on tenant.example.test"`)), "configuration exception hid executable field")
	refresh := strings.Replace(body, "fugue.cell-producer-reconfiguration/v1", "fugue.producer-dependency-refresh/v1", 1)
	maskedRefresh := string(businessCouplingSource(path, []byte(refresh)))
	testkit.Require(t, !(!strings.Contains(maskedRefresh, `"hostname":"configuration-hostname"`) || !strings.Contains(maskedRefresh, `"command":"branch on tenant.example.test"`)), "dependency refresh must mask only typed hostname configuration")
	for _, other := range []string{"internal/api/routing.go", path + ".go", strings.Replace(path, "/cell-example", "/nested/cell-example", 1)} {
		testkit.Require(t, string(businessCouplingSource(other, []byte(body))) == body, "exception applied outside typed declaration")
	}
	unknown := strings.Replace(body, "fugue.cell-producer-reconfiguration/v1", "arbitrary/v1", 1)
	testkit.Require(t, string(businessCouplingSource(path, []byte(unknown))) == unknown, "unknown schema exempted")
}

func businessCouplingVariants(value string) []string {
	encoded := base64.StdEncoding.EncodeToString([]byte(value))
	percent := ""
	unicodeEscaped := ""
	for _, b := range []byte(value) {
		percent += fmt.Sprintf("%%%02x", b)
		unicodeEscaped += fmt.Sprintf("\\u%04x", b)
	}
	return []string{value, strings.ToUpper(value), url.PathEscape(value), percent, unicodeEscaped, encoded}
}

func rejectBusinessAppToken(path, text, token string) error {
	for offset := 0; ; {
		index := strings.Index(text[offset:], token)
		if index < 0 {
			return nil
		}
		index += offset
		beforeDigit := index > 0 && text[index-1] >= '0' && text[index-1] <= '9'
		after := index + len(token)
		afterDigit := after < len(text) && text[after] >= '0' && text[after] <= '9'
		if !beforeDigit && !afterDigit && !allowedRegistryRangeToken(path, text, index, token) {
			return fmt.Errorf("tracked source %s contains business app token", path)
		}
		offset = after
	}
}

func allowedRegistryRangeToken(path, text string, index int, token string) bool {
	lineStart := strings.LastIndex(text[:index], "\n") + 1
	lineEnd := strings.Index(text[index:], "\n")
	if lineEnd < 0 {
		lineEnd = len(text)
	} else {
		lineEnd += index
	}
	line := strings.TrimSpace(text[lineStart:lineEnd])
	allowed := map[string]map[string]struct{}{
		"cmd/fugue-image-cache/main.go": {
			`return "` + token + `"`: {},
		},
		"scripts/verify_registry_image.py": {
			`{"range": "bytes=` + token + `"},`: {},
			`match = re.fullmatch(r"bytes\s+` + token + `/(\d+)", content_range, flags=re.ignorecase)`: {},
		},
		"scripts/test_verify_registry_image.py": {
			`if self.headers.get("range") == "bytes=` + token + `" and body:`: {},
			`content_range = f"bytes ` + token + `/{len(body)}"`:              {},
		},
	}
	lines, ok := allowed[path]
	if !ok {
		return false
	}
	_, ok = lines[line]
	return ok
}
