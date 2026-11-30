package sourceimport

import (
	"crypto/rand"
	"fmt"
	"net"
	"net/url"
	"sort"
	"strings"

	"fugue/internal/model"
)

type primaryServiceSelectionPolicy struct{}

type backingOwnerSelectionPolicy struct{}

var defaultPrimaryServiceSelectionPolicy = primaryServiceSelectionPolicy{}
var defaultBackingOwnerSelectionPolicy = backingOwnerSelectionPolicy{}

func SelectPrimaryTopologyService(services []ComposeService, preferred string) (ComposeService, error) {
	service, _, err := resolveTopologyPrimaryServiceFromPlan(services, preferred)
	return service, err
}

func RewriteServiceEnvironment(env map[string]string, hosts map[string]string) map[string]string {
	return rewriteTopologyEnvironment(env, hosts)
}

func ApplyManagedPostgresEnvironment(env map[string]string, spec model.AppPostgresSpec) map[string]string {
	out, _ := applyManagedPostgresBindingEnvironment("", env, spec)
	return out
}

func (primaryServiceSelectionPolicy) score(service ComposeService) int {
	score := 0
	if service.Published {
		score += 100
	}
	switch service.Name {
	case "web":
		score += 90
	case "frontend":
		score += 80
	case "app":
		score += 70
	case "site":
		score += 60
	case "ui":
		score += 50
	case "api":
		score += 40
	}
	if strings.Contains(service.Name, "front") || strings.Contains(service.Name, "web") {
		score += 20
	}
	switch service.InternalPort {
	case 80, 3000, 8080, 443:
		score += 10
	}
	return score
}

func (backingOwnerSelectionPolicy) score(service ComposeService) int {
	score := 0
	switch service.Name {
	case "api":
		score += 100
	case "backend":
		score += 90
	case "server":
		score += 80
	case "app":
		score += 60
	}
	if strings.Contains(service.Name, "api") || strings.Contains(service.Name, "back") {
		score += 30
	}
	return score
}

func AnalyzeNormalizedTopology(topology NormalizedTopology, preferredPrimary string) (TopologyPlan, error) {
	servicesByName := make(map[string]ComposeService, len(topology.Services))
	deployable := make([]ComposeService, 0, len(topology.Services))
	for _, service := range topology.Services {
		servicesByName[service.Name] = service
		if service.Kind == ComposeServiceKindApp {
			deployable = append(deployable, service)
		}
	}
	if len(deployable) == 0 {
		return TopologyPlan{}, fmt.Errorf("topology does not define any deployable application services")
	}
	dependencyWarnings, err := validateTopologyDependencies(deployable, servicesByName)
	if err != nil {
		return TopologyPlan{}, err
	}

	bindingsBySource := make(map[string][]ServiceBinding, len(topology.Services))
	inferenceReport := append([]TopologyInference(nil), topology.InferenceReport...)
	for _, service := range topology.Services {
		bindings, inferred := inferBindingsForService(service, servicesByName)
		bindingsBySource[service.Name] = bindings
		inferenceReport = append(inferenceReport, inferred...)
	}

	primaryService, primaryInferences, err := resolveTopologyPrimaryServiceFromPlan(deployable, firstNonEmptyString(strings.TrimSpace(preferredPrimary), strings.TrimSpace(topology.PrimaryService)))
	if err != nil {
		return TopologyPlan{}, err
	}
	inferenceReport = append(inferenceReport, primaryInferences...)

	managedBackings := make(map[string]ManagedBackingPlan)
	warnings := append([]string(nil), topology.Warnings...)
	warnings = append(warnings, dependencyWarnings...)
	for _, service := range topology.Services {
		if !managedBackingService(service) {
			continue
		}
		consumers := bindingConsumersForService(deployable, bindingsBySource, service.Name)
		if len(consumers) == 0 {
			warnings = append(warnings, fmt.Sprintf("backing service %q has no detected consumer and will not be provisioned as managed %s", service.Name, service.ServiceType))
			inferenceReport = appendInference(inferenceReport, InferenceLevelWarning, "binding", service.Name, "no consumer was found for managed backing service %q", service.Name)
			continue
		}

		ownerService, ownerInferences, err := resolveManagedBackingOwner(service, consumers)
		if err != nil {
			return TopologyPlan{}, err
		}
		inferenceReport = append(inferenceReport, ownerInferences...)
		managedBackings[service.Name] = ManagedBackingPlan{
			Service:      service,
			OwnerService: ownerService,
			Consumers:    consumerNames(consumers),
		}
	}

	plan := TopologyPlan{
		Topology:         topology,
		PrimaryService:   primaryService.Name,
		Deployable:       orderDeployableServices(deployable, primaryService.Name),
		BindingsBySource: bindingsBySource,
		ManagedBackings:  managedBackings,
		Warnings:         warnings,
		InferenceReport:  inferenceReport,
	}
	return plan, nil
}

func ResolveTopologyServiceEnvironment(plan TopologyPlan, serviceName string, deployment TopologyDeployment) (map[string]string, []TopologyInference, error) {
	serviceName = slugifyOptional(serviceName)
	if serviceName == "" {
		return nil, nil, nil
	}
	service, ok := findTopologyService(plan.Topology.Services, serviceName)
	if !ok {
		return nil, nil, fmt.Errorf("compose service %q not found in source topology", serviceName)
	}

	hosts := cloneStringMapLocal(deployment.ServiceHosts)
	if hosts == nil {
		hosts = map[string]string{}
	}
	for backingService, backing := range plan.ManagedBackings {
		spec, ok := deployment.ManagedPostgresByOwner[backing.OwnerService]
		if !ok || strings.TrimSpace(spec.ServiceName) == "" {
			continue
		}
		// Normalize legacy specs too, so retries of an import created before the
		// DNS-safe naming fix converge on the same runtime Service name.
		spec.ServiceName = model.NormalizePostgresServiceName(spec.ServiceName, "")
		hosts[backingService] = strings.TrimSpace(spec.ServiceName)
	}

	original := cloneStringMapLocal(service.Environment)
	rewritten := rewriteTopologyEnvironment(service.Environment, hosts)
	inferenceReport := buildEnvRewriteInference(service.Name, original, rewritten)
	if spec, ok := deployment.ManagedPostgresByOwner[service.Name]; ok {
		spec.ServiceName = model.NormalizePostgresServiceName(spec.ServiceName, "")
		managedEnv, managedInference := applyManagedPostgresBindingEnvironment(service.Name, rewritten, spec)
		rewritten = managedEnv
		inferenceReport = append(inferenceReport, managedInference...)
		if _, configured := rewritten["DB_SCHEMA_MIGRATION_MODE"]; !configured {
			rewritten["DB_SCHEMA_MIGRATION_MODE"] = "auto"
			inferenceReport = appendInference(inferenceReport, InferenceLevelInfo, "managed_migration", service.Name, "enabled automatic schema migration for a managed Postgres dependency")
		}
	}
	if plan.Topology.SourceKind == TopologySourceKindFugue {
		var err error
		rewritten, err = resolveFugueManifestEnvironmentReferences(rewritten, plan.Topology, deployment.ServicePublicHosts)
		if err != nil {
			return nil, inferenceReport, err
		}
	}
	if len(rewritten) == 0 {
		return nil, inferenceReport, nil
	}
	return rewritten, inferenceReport, nil
}

// ResolveTopologyServiceRuntime uses the same service identities as env
// resolution. A Service only routes to ready Pods, so this also gates later
// Pod replacements that are not started by a Fugue deploy operation.
func ResolveTopologyServiceRuntime(plan TopologyPlan, service ComposeService, deployment TopologyDeployment) (*model.AppComposeRuntime, error) {
	readiness, err := service.ExecReadiness()
	if err != nil {
		return nil, err
	}
	checks := &model.AppComposeRuntime{Readiness: readiness}
	for _, name := range service.DependsOn {
		rule := service.DependencyRule(name)
		if !rule.Required || rule.Condition != ComposeDependencyHealthy {
			continue
		}
		if backing, ok := plan.ManagedBackings[name]; ok {
			if postgres, ok := deployment.ManagedPostgresByOwner[backing.OwnerService]; ok && strings.TrimSpace(postgres.ServiceName) != "" {
				host := model.NormalizePostgresServiceName(postgres.ServiceName, "")
				checks.StartupEndpoints = append(checks.StartupEndpoints, model.AppStartupTCPDependency{Host: host, Port: 5432})
			}
			continue
		}
		checks.HealthyServices = append(checks.HealthyServices, name)
		host := deployment.ServiceHosts[name]
		if port := deployment.ServicePorts[name]; host != "" && port > 0 {
			checks.StartupEndpoints = append(checks.StartupEndpoints, model.AppStartupTCPDependency{Host: host, Port: port})
		}
	}
	return checks, nil
}

func TopologyDeployDependencies(plan TopologyPlan, serviceName string) []string {
	serviceName = strings.TrimSpace(serviceName)
	seen := map[string]struct{}{}
	var dependencies []string
	for _, binding := range plan.BindingsBySource[serviceName] {
		switch strings.TrimSpace(binding.Source) {
		case "", BindingSourceExplicit, BindingSourceDependsOn:
		default:
			continue
		}
		dependency := strings.TrimSpace(binding.Service)
		if dependency == "" || dependency == serviceName {
			continue
		}
		if _, exists := findTopologyService(plan.Deployable, dependency); !exists {
			continue
		}
		if _, exists := seen[dependency]; !exists {
			seen[dependency] = struct{}{}
			dependencies = append(dependencies, dependency)
		}
	}
	sort.Strings(dependencies)
	return dependencies
}

// resolveFugueManifestEnvironmentReferences expands the small, typed set of
// runtime references supported by Fugue manifest v2. These references are
// resolved only after routes have been allocated, so a manifest can remain
// portable while still binding browser-facing security settings to the actual
// public origin selected for the project.
func resolveFugueManifestEnvironmentReferences(env map[string]string, topology NormalizedTopology, publicHosts map[string]string) (map[string]string, error) {
	if len(env) == 0 {
		return env, nil
	}
	entrypoints := make(map[string]TopologyEntrypoint, len(topology.Entrypoints))
	for _, entrypoint := range topology.Entrypoints {
		if name := slugifyOptional(entrypoint.Name); name != "" {
			entrypoints[name] = entrypoint
		}
	}
	domains := make(map[string]TopologyDomain, len(topology.Domains))
	for _, domain := range topology.Domains {
		if name := slugifyOptional(domain.Name); name != "" {
			domains[name] = domain
		}
	}
	resolved := cloneStringMapLocal(env)
	for key, value := range resolved {
		updated, err := resolveFugueManifestEnvironmentValue(value, entrypoints, domains, publicHosts)
		if err != nil {
			return nil, fmt.Errorf("resolve fugue manifest environment %s: %w", key, err)
		}
		resolved[key] = updated
	}
	return resolved, nil
}

func resolveFugueManifestEnvironmentValue(value string, entrypoints map[string]TopologyEntrypoint, domains map[string]TopologyDomain, publicHosts map[string]string) (string, error) {
	for {
		start := strings.Index(value, "${FUGUE_ENTRYPOINT_")
		if start < 0 {
			return value, nil
		}
		end := strings.IndexByte(value[start:], '}')
		if end < 0 {
			return "", fmt.Errorf("unterminated runtime reference")
		}
		end += start
		token := value[start+2 : end]
		kind, ref, ok := strings.Cut(token, ":")
		if !ok || strings.TrimSpace(ref) == "" {
			return "", fmt.Errorf("invalid runtime reference %q", token)
		}
		entrypoint, exists := entrypoints[slugifyOptional(ref)]
		if !exists {
			return "", fmt.Errorf("entrypoint %q was not declared", ref)
		}
		host := ""
		scheme := "https"
		if domain, ok := domains[slugifyOptional(entrypoint.Domain)]; ok {
			host = strings.TrimSpace(domain.Host)
			if strings.EqualFold(strings.TrimSpace(domain.TLS), "disabled") || strings.EqualFold(strings.TrimSpace(domain.TLS), "none") || strings.EqualFold(strings.TrimSpace(domain.TLS), "http") {
				scheme = "http"
			}
		}
		if host == "" {
			for _, route := range entrypoint.Routes {
				if candidate := strings.TrimSpace(publicHosts[slugifyOptional(route.Service)]); candidate != "" {
					host = candidate
					break
				}
			}
		}
		if host == "" {
			return "", fmt.Errorf("entrypoint %q has no resolved public host", ref)
		}
		replacement := host
		switch strings.TrimSpace(kind) {
		case "FUGUE_ENTRYPOINT_HOST":
		case "FUGUE_ENTRYPOINT_ORIGIN":
			replacement = scheme + "://" + host
		default:
			return "", fmt.Errorf("unsupported runtime reference %q", token)
		}
		value = value[:start] + replacement + value[end+1:]
	}
}

func ManagedPostgresSpec(service ComposeService, ownerAppName string) (model.AppPostgresSpec, error) {
	spec := model.AppPostgresSpec{}
	if service.Postgres != nil {
		spec = *service.Postgres
	}
	if strings.TrimSpace(spec.Image) == "" {
		spec.Image = model.NormalizeManagedPostgresImage(service.Image)
	}
	if strings.TrimSpace(spec.Database) == "" {
		spec.Database = firstNonEmptyComposeValue(service.Environment, "POSTGRES_DB", "POSTGRES_DATABASE", "DB_NAME")
	}
	if strings.TrimSpace(spec.User) == "" {
		spec.User = firstNonEmptyComposeValue(service.Environment, "POSTGRES_USER", "DB_USER")
	}
	if service.Postgres == nil && strings.EqualFold(strings.TrimSpace(spec.User), "postgres") {
		spec.User = ""
	}
	if strings.TrimSpace(spec.Password) == "" {
		spec.Password = firstNonEmptyComposeValue(service.Environment, "POSTGRES_PASSWORD", "DB_PASSWORD")
	}
	if strings.TrimSpace(spec.ServiceName) == "" {
		spec.ServiceName = model.Slugify(ownerAppName + "-" + service.Name + "-postgres")
	}
	// Runtime Kubernetes resources canonicalize managed Postgres names with a
	// DNS-safe leading prefix. Persist and inject that same name so app
	// DATABASE_URL values resolve to the Service Fugue actually creates. Keep
	// this normalization at topology construction time so every importer path
	// shares the same service identity and generated env values remain routable
	// across fresh and repeated topology imports.
	spec.ServiceName = model.NormalizePostgresServiceName(spec.ServiceName, ownerAppName+"-"+service.Name+"-postgres")
	spec.Image = model.NormalizeManagedPostgresImage(spec.Image)
	if spec.Database == "" {
		spec.Database = ownerAppName
	}
	if spec.User == "" {
		spec.User = model.DefaultManagedPostgresUser(ownerAppName)
	}
	if err := model.ValidateManagedPostgresUser(ownerAppName, spec); err != nil {
		return model.AppPostgresSpec{}, fmt.Errorf("invalid postgres config for compose service %q: %w", service.Name, err)
	}
	if spec.Password == "" {
		password, err := randomHex(24)
		if err != nil {
			return model.AppPostgresSpec{}, fmt.Errorf("generate postgres password for compose service %q: %w", service.Name, err)
		}
		spec.Password = password
	}
	if spec.ServiceName == "" {
		spec.ServiceName = model.Slugify(ownerAppName + "-postgres")
	}
	return spec, nil
}

func firstNonEmptyComposeValue(env map[string]string, keys ...string) string {
	for _, key := range keys {
		if value := strings.TrimSpace(env[key]); value != "" {
			if isComposeMissingRequiredEnvValue(value) {
				continue
			}
			return value
		}
	}
	return ""
}

func randomHex(numBytes int) (string, error) {
	if numBytes <= 0 {
		return "", nil
	}
	buf := make([]byte, numBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", buf), nil
}

func validateTopologyDependencies(deployable []ComposeService, servicesByName map[string]ComposeService) ([]string, error) {
	var warnings []string
	for _, service := range deployable {
		if _, err := service.ExecReadiness(); err != nil {
			return nil, err
		}
		if service.Healthcheck != nil && (service.Healthcheck.StartPeriod != "" || service.Healthcheck.StartInterval != "") {
			warnings = append(warnings, fmt.Sprintf("compose service %q uses readiness checks from startup; Docker healthcheck start_period/start_interval are not applied", service.Name))
		}
		for _, dep := range service.DependsOn {
			rule := service.DependencyRule(dep)
			target, exists := servicesByName[dep]
			if !rule.Required {
				warnings = append(warnings, fmt.Sprintf("compose service %q has optional dependency %q; it does not block activation", service.Name, dep))
				continue
			}
			if !exists {
				return nil, fmt.Errorf("compose service %q depends_on unsupported service %q", service.Name, dep)
			}
			if rule.Condition == ComposeDependencyCompleted {
				return nil, fmt.Errorf("compose service %q depends on %q with service_completed_successfully, which requires a one-shot job", service.Name, dep)
			}
			if rule.Condition == ComposeDependencyHealthy && !managedBackingService(target) {
				readiness, err := target.ExecReadiness()
				if err != nil {
					return nil, err
				}
				if readiness == nil {
					return nil, fmt.Errorf("compose service %q requires service_healthy for %q, which needs an enabled topology healthcheck", service.Name, dep)
				}
			}
		}
	}
	// Include explicit workload bindings, which are also blocking deploy edges.
	visiting, done := map[string]bool{}, map[string]bool{}
	var visit func(string) error
	visit = func(name string) error {
		if visiting[name] {
			return fmt.Errorf("cyclic compose deployment dependency at service %q", name)
		}
		if done[name] {
			return nil
		}
		visiting[name] = true
		service := servicesByName[name]
		deps := make([]string, 0, len(service.DependsOn)+len(service.Bindings))
		for _, dep := range service.DependsOn {
			if service.DependencyRule(dep).Required {
				deps = append(deps, dep)
			}
		}
		for _, binding := range service.Bindings {
			if binding.Service != name {
				deps = append(deps, binding.Service)
			}
		}
		for _, dep := range deps {
			if servicesByName[dep].Kind == ComposeServiceKindApp {
				if err := visit(dep); err != nil {
					return err
				}
			}
		}
		delete(visiting, name)
		done[name] = true
		return nil
	}
	for _, service := range deployable {
		if err := visit(service.Name); err != nil {
			return nil, err
		}
	}
	return warnings, nil
}

func findTopologyService(services []ComposeService, name string) (ComposeService, bool) {
	for _, service := range services {
		if service.Name == name {
			return service, true
		}
	}
	return ComposeService{}, false
}

func resolveTopologyPrimaryServiceFromPlan(services []ComposeService, preferred string) (ComposeService, []TopologyInference, error) {
	preferred = strings.TrimSpace(preferred)
	if preferred != "" {
		preferred = slugifyOptional(preferred)
		for _, service := range services {
			if service.Name == preferred {
				return service, appendInference(nil, InferenceLevelInfo, "primary_service", service.Name, "selected primary service %q from explicit metadata", service.Name), nil
			}
		}
		return ComposeService{}, nil, fmt.Errorf("primary service %q does not exist", preferred)
	}
	best := services[0]
	bestScore := defaultPrimaryServiceSelectionPolicy.score(best)
	for _, service := range services[1:] {
		score := defaultPrimaryServiceSelectionPolicy.score(service)
		if score > bestScore || (score == bestScore && service.Name < best.Name) {
			best = service
			bestScore = score
		}
	}
	return best, appendInference(nil, InferenceLevelInfo, "primary_service", best.Name, "selected primary service %q using naming and port heuristics", best.Name), nil
}

func inferBindingsForService(service ComposeService, servicesByName map[string]ComposeService) ([]ServiceBinding, []TopologyInference) {
	bindings := append([]ServiceBinding(nil), service.Bindings...)
	inferenceReport := make([]TopologyInference, 0)
	for _, binding := range service.Bindings {
		inferenceReport = appendInference(inferenceReport, InferenceLevelInfo, "binding", service.Name, "kept explicit binding from %q to %q", service.Name, binding.Service)
	}
	for _, dep := range service.DependsOn {
		if _, ok := servicesByName[dep]; !ok || !service.DependencyRule(dep).Required {
			continue
		}
		bindings = append(bindings, ServiceBinding{Service: dep, Source: BindingSourceDependsOn})
	}
	for candidate := range servicesByName {
		if candidate == service.Name {
			continue
		}
		if environmentReferencesService(service.Environment, candidate) {
			bindings = append(bindings, ServiceBinding{Service: candidate, Source: BindingSourceEnv})
		}
	}
	bindings = uniqueBindings(bindings)
	for _, binding := range bindings {
		if binding.Source == BindingSourceExplicit {
			continue
		}
		inferenceReport = appendInference(inferenceReport, InferenceLevelInfo, "binding", service.Name, "inferred binding from %q to %q via %s", service.Name, binding.Service, binding.Source)
	}
	return bindings, inferenceReport
}

func bindingConsumersForService(services []ComposeService, bindingsBySource map[string][]ServiceBinding, target string) []ComposeService {
	consumers := make([]ComposeService, 0)
	for _, service := range services {
		for _, binding := range bindingsBySource[service.Name] {
			if binding.Service == target {
				consumers = append(consumers, service)
				break
			}
		}
	}
	return consumers
}

func resolveManagedBackingOwner(service ComposeService, consumers []ComposeService) (string, []TopologyInference, error) {
	if owner := slugifyOptional(service.OwnerService); owner != "" {
		for _, consumer := range consumers {
			if consumer.Name == owner {
				return owner, appendInference(nil, InferenceLevelInfo, "owner", service.Name, "assigned managed backing service %q to explicit owner %q", service.Name, owner), nil
			}
		}
		return "", nil, fmt.Errorf("managed backing service %q declares owner_service %q but no matching consumer exists", service.Name, service.OwnerService)
	}
	best := consumers[0]
	bestScore := defaultBackingOwnerSelectionPolicy.score(best)
	for _, consumer := range consumers[1:] {
		score := defaultBackingOwnerSelectionPolicy.score(consumer)
		if score > bestScore || (score == bestScore && consumer.Name < best.Name) {
			best = consumer
			bestScore = score
		}
	}
	return best.Name, appendInference(nil, InferenceLevelInfo, "owner", service.Name, "assigned managed backing service %q to inferred owner %q", service.Name, best.Name), nil
}

func consumerNames(consumers []ComposeService) []string {
	names := make([]string, 0, len(consumers))
	for _, consumer := range consumers {
		names = append(names, consumer.Name)
	}
	sort.Strings(names)
	return names
}

func orderDeployableServices(services []ComposeService, primary string) []ComposeService {
	ordered := make([]ComposeService, 0, len(services))
	for _, service := range services {
		if service.Name == primary {
			ordered = append(ordered, service)
			break
		}
	}
	for _, service := range services {
		if service.Name == primary {
			continue
		}
		ordered = append(ordered, service)
	}
	return ordered
}

func rewriteTopologyEnvironment(env map[string]string, hosts map[string]string) map[string]string {
	if len(env) == 0 {
		return nil
	}
	out := make(map[string]string, len(env))
	for key, value := range env {
		if topologyEnvKeyUsesLogicalServiceName(key) {
			out[key] = strings.TrimSpace(value)
			continue
		}
		out[key] = rewriteTopologyEnvValue(value, hosts)
	}
	return out
}

func applyManagedPostgresBindingEnvironment(ownerService string, env map[string]string, spec model.AppPostgresSpec) (map[string]string, []TopologyInference) {
	if len(env) == 0 {
		return nil, nil
	}
	out := cloneStringMapLocal(env)
	host := strings.TrimSpace(spec.ServiceName)
	overrideManagedEnvIfPresent(out, "DB_HOST", host)
	overrideManagedEnvIfPresent(out, "POSTGRES_HOST", host)
	overrideManagedEnvIfPresent(out, "DATABASE_HOST", host)
	overrideManagedEnvIfPresent(out, "DB_PORT", "5432")
	overrideManagedEnvIfPresent(out, "POSTGRES_PORT", "5432")
	overrideManagedEnvIfPresent(out, "DATABASE_PORT", "5432")
	overrideManagedEnvIfPresent(out, "DB_NAME", spec.Database)
	overrideManagedEnvIfPresent(out, "POSTGRES_DB", spec.Database)
	overrideManagedEnvIfPresent(out, "POSTGRES_DATABASE", spec.Database)
	overrideManagedEnvIfPresent(out, "DATABASE_DBNAME", spec.Database)
	overrideManagedEnvIfPresent(out, "DATABASE_NAME", spec.Database)
	overrideManagedEnvIfPresent(out, "DB_USER", spec.User)
	overrideManagedEnvIfPresent(out, "POSTGRES_USER", spec.User)
	overrideManagedEnvIfPresent(out, "DATABASE_USER", spec.User)
	overrideManagedEnvIfPresent(out, "DB_PASSWORD", spec.Password)
	overrideManagedEnvIfPresent(out, "POSTGRES_PASSWORD", spec.Password)
	overrideManagedEnvIfPresent(out, "DATABASE_PASSWORD", spec.Password)
	for key, value := range out {
		if rewritten, ok := rewriteManagedPostgresURL(value, spec); ok {
			out[key] = rewritten
		}
	}
	return out, buildManagedEnvInference(ownerService, env, out)
}

func overrideManagedEnvIfPresent(env map[string]string, key, value string) {
	if _, ok := env[key]; ok {
		env[key] = value
	}
}

func rewriteManagedPostgresURL(value string, spec model.AppPostgresSpec) (string, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return value, false
	}
	// Compose interpolation marks an unavailable required variable with an
	// internal sentinel before topology planning. A managed Postgres service
	// owns these credentials, so resolve the sentinel before parsing the URL;
	// otherwise DATABASE_URL would fail validation even though Fugue generated
	// the replacement credentials.
	value = replaceComposeRequiredSentinels(value, func(name string) string {
		switch strings.ToUpper(strings.TrimSpace(name)) {
		case "POSTGRES_PASSWORD", "DB_PASSWORD", "DATABASE_PASSWORD":
			return spec.Password
		case "POSTGRES_USER", "DB_USER", "DATABASE_USER":
			return spec.User
		case "POSTGRES_DB", "POSTGRES_DATABASE", "DB_NAME", "DATABASE_NAME", "DATABASE_DBNAME":
			return spec.Database
		default:
			return ""
		}
	})
	parsed, err := url.Parse(value)
	if err != nil || parsed.Scheme == "" || parsed.Hostname() == "" {
		return value, false
	}
	if !strings.Contains(strings.ToLower(parsed.Scheme), "postgres") {
		return value, false
	}
	host := strings.TrimSpace(spec.ServiceName)
	rwHost := model.PostgresRWServiceName(spec.ServiceName)
	// Keep accepting the pre-normalization host for apps created before this
	// fix; new writes always use the canonical runtime Service name.
	legacyHost := strings.TrimPrefix(host, "postgres-")
	if !strings.EqualFold(parsed.Hostname(), host) && !strings.EqualFold(parsed.Hostname(), rwHost) && !strings.EqualFold(parsed.Hostname(), legacyHost) {
		return value, false
	}
	port := parsed.Port()
	if port == "" {
		port = "5432"
	}
	parsed.Host = net.JoinHostPort(host, port)
	parsed.User = url.UserPassword(spec.User, spec.Password)
	if db := strings.TrimSpace(spec.Database); db != "" {
		parsed.Path = "/" + strings.TrimPrefix(db, "/")
	}
	return parsed.String(), true
}

func replaceComposeRequiredSentinels(value string, resolve func(string) string) string {
	for {
		start := strings.Index(value, composeMissingRequiredEnvPrefix)
		if start < 0 {
			return value
		}
		rest := value[start+len(composeMissingRequiredEnvPrefix):]
		end := strings.Index(rest, composeMissingRequiredEnvSuffix)
		if end < 0 {
			return value
		}
		raw := rest[:end]
		name := strings.Fields(raw)
		if len(name) == 0 {
			return value
		}
		replacement := resolve(name[0])
		if replacement == "" {
			return value
		}
		end += start + len(composeMissingRequiredEnvPrefix) + len(composeMissingRequiredEnvSuffix)
		value = value[:start] + replacement + value[end:]
	}
}

func rewriteTopologyEnvValue(value string, hosts map[string]string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return value
	}
	if replacement, ok := hosts[value]; ok {
		return replacement
	}
	if parsed, err := url.Parse(value); err == nil && parsed.Scheme != "" && parsed.Host != "" {
		host := parsed.Hostname()
		if replacement, ok := hosts[host]; ok {
			if port := parsed.Port(); port != "" {
				parsed.Host = net.JoinHostPort(replacement, port)
			} else {
				parsed.Host = replacement
			}
			return parsed.String()
		}
	}
	if host, port, err := net.SplitHostPort(value); err == nil {
		if replacement, ok := hosts[host]; ok {
			return net.JoinHostPort(replacement, port)
		}
	}
	for service, replacement := range hosts {
		value = strings.ReplaceAll(value, "://"+service+":", "://"+replacement+":")
		value = strings.ReplaceAll(value, "://"+service+"/", "://"+replacement+"/")
		value = strings.ReplaceAll(value, "@"+service+":", "@"+replacement+":")
		value = strings.ReplaceAll(value, "@"+service+"/", "@"+replacement+"/")
	}
	return value
}

func environmentReferencesService(env map[string]string, service string) bool {
	for key, value := range env {
		if topologyEnvKeyUsesLogicalServiceName(key) {
			continue
		}
		if envValueReferencesService(value, service) {
			return true
		}
	}
	return false
}

func topologyEnvKeyUsesLogicalServiceName(key string) bool {
	key = strings.TrimSpace(strings.ToUpper(key))
	if key == "" {
		return false
	}
	return strings.HasSuffix(key, "_COMPOSE_SERVICE")
}

func envValueReferencesService(value, service string) bool {
	value = strings.TrimSpace(value)
	if value == "" {
		return false
	}
	if value == service {
		return true
	}
	if parsed, err := url.Parse(value); err == nil && parsed.Scheme != "" && parsed.Hostname() == service {
		return true
	}
	if host, _, err := net.SplitHostPort(value); err == nil && host == service {
		return true
	}
	return strings.Contains(value, "://"+service+":") ||
		strings.Contains(value, "://"+service+"/") ||
		strings.Contains(value, "@"+service+":") ||
		strings.Contains(value, "@"+service+"/")
}

func buildEnvRewriteInference(serviceName string, before, after map[string]string) []TopologyInference {
	if len(before) == 0 || len(after) == 0 {
		return nil
	}
	keys := make([]string, 0, len(after))
	for key := range after {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	report := make([]TopologyInference, 0)
	for _, key := range keys {
		beforeValue, beforeOK := before[key]
		afterValue, afterOK := after[key]
		if !beforeOK || !afterOK || beforeValue == afterValue {
			continue
		}
		report = appendInference(report, InferenceLevelInfo, "env_rewrite", serviceName, "rewrote env key %q to target the deployed topology", key)
	}
	return report
}

func buildManagedEnvInference(serviceName string, before, after map[string]string) []TopologyInference {
	if len(before) == 0 || len(after) == 0 {
		return nil
	}
	keys := make([]string, 0, len(after))
	for key := range after {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	report := make([]TopologyInference, 0)
	for _, key := range keys {
		beforeValue, beforeOK := before[key]
		afterValue, afterOK := after[key]
		if !beforeOK || !afterOK || beforeValue == afterValue {
			continue
		}
		report = appendInference(report, InferenceLevelInfo, "managed_env", serviceName, "updated env key %q from managed postgres binding", key)
	}
	return report
}
