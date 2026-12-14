package api

import (
	"context"
	"fugue/internal/localpvsafety"
	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/store/storetest"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestRobustnessStatusRequiresPlatformAdmin(t *testing.T) {
	t.Parallel()
	_, server, apiKey, _, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	mustJSONRequest(t, server, http.MethodGet, "/v1/admin/robustness/status", apiKey, nil, http.StatusForbidden)
}

func TestRobustnessStatusExposesStructuredChecksAndIncidents(t *testing.T) {
	t.Parallel()
	_, server, _, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	configureRobustnessTestPreflight(t, server)
	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/admin/robustness/status", platformAdminKey, nil, http.StatusOK)
	var response model.RobustnessStatusResponse
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, !response.Status.GeneratedAt.IsZero(), "expected generated_at to be set: %+v", response.Status)
	testkit.Requiref(t, len(response.Status.Checks) != 0, "expected structured robustness checks: %+v", response.Status)
	testkit.Requiref(t, hasRobustnessCheck(response.Status.Checks, "dns_preflight"), "expected dns_preflight check in %+v", response.Status.Checks)
	testkit.Requiref(t, len(response.Status.Incidents) != 0, "expected incidents from missing DNS nodes in test fixture: %+v", response.Status)
	testkit.Requiref(t, response.Status.BlockRollout, "expected missing DNS nodes to block rollout: %+v", response.Status)
	for _, want := range []string{"generated_artifact_edge_route_intent", "generated_artifact_edge_dns_bundle", "backup_backend_readiness", "operation_inventory"} {
		testkit.Requiref(t, hasRobustnessCheck(response.Status.Checks, want), "expected robustness check %q in %+v", want, response.Status.Checks)
	}
}

func TestRobustnessStatusIncludesNodeBackupAndOperationEvidence(t *testing.T) {
	t.Parallel()
	storeState, server, _, platformAdminKey, app, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	configureRobustnessTestPreflight(t, server)
	now := time.Now().UTC()
	testkit.NoErr(t, recordActiveEdgeHeartbeatForAPITest(t, storeState, model.EdgeNode{ID: "edge-us-1", EdgeGroupID: "edge-group-country-us", Status: model.EdgeHealthHealthy, Healthy: true, PublicIPv4: "203.0.113.10", RouteBundleVersion: "routegen_live", ServingGeneration: "routegen_live", LKGGeneration: "routegen_live", CaddyRouteCount: 3, CaddyAppliedVersion: "routegen_live", TLSStatus: model.EdgeTLSStatusReady, LastSeenAt: &now, LastHeartbeatAt: &now}), "record edge heartbeat")
	testkit.NoErr(t, testkit.Err(storeState.UpdateDNSHeartbeat(model.DNSNode{ID: "dns-us-1", EdgeGroupID: "edge-group-country-us", Status: model.EdgeHealthHealthy, Healthy: true, PublicIPv4: "198.51.100.10", Zone: "fugue.pro", DNSBundleVersion: "dnsgen_live", ServingGeneration: "dnsgen_live", LKGGeneration: "dnsgen_live", RecordCount: 4, CacheStatus: "ready", UDPListen: true, TCPListen: true, LastSeenAt: &now, LastHeartbeatAt: &now})), "record dns heartbeat")
	replicas := 2
	testkit.NoErr(t, testkit.Err(storeState.CreateOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeScale, DesiredReplicas: &replicas})), "create operation")
	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/admin/robustness/status", platformAdminKey, nil, http.StatusOK)
	var response model.RobustnessStatusResponse
	mustDecodeJSON(t, recorder, &response)
	for _, want := range []string{"edge_route_generation_drift", "edge_caddy_reload", "dns_generation_drift", "dns_node_lkg_reporting", "backup_artifact_integrity", "operation_stuck_detection"} {
		testkit.Requiref(t, hasRobustnessCheck(response.Status.Checks, want), "expected robustness check %q in %+v", want, response.Status.Checks)
	}
}

func TestRobustnessStatusDetectsManagedPostgresRuntimeNotReady(t *testing.T) {
	t.Parallel()
	storeState, server, _, platformAdminKey, app, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	configureRobustnessTestPreflight(t, server)
	raiseManagedTestCap(t, storeState, app.TenantID)
	dbApp := testkit.Must(storeState.CreateApp(app.TenantID, app.ProjectID, "database-app", "", model.AppSpec{Image: "ghcr.io/example/database-app:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared", Postgres: &model.AppPostgresSpec{RuntimeID: "runtime_managed_shared", Database: "app", User: "app", Password: "postgres-password-123", ServiceName: "database-app-postgres", StorageSize: "5Gi", StorageClassName: "fugue-postgres-rwo", PrimaryNodeName: "node-a", Instances: 1, SynchronousReplicas: 0}}))(t)
	testkit.Requiref(t, len(dbApp.BackingServices) == 1, "expected owned postgres backing service, got %+v", dbApp.BackingServices)
	startedAt := time.Now().UTC().Add(-5 * time.Minute)
	testkit.NoErr(t, storeState.SyncManagedAppRuntimeStatus(dbApp.ID, &startedAt, &startedAt, []store.ManagedBackingServiceRuntimeStatus{{ServiceID: dbApp.BackingServices[0].ID, CurrentRuntimeStartedAt: &startedAt, CurrentRuntimeReadyAt: nil}}), "sync runtime status")
	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/admin/robustness/status", platformAdminKey, nil, http.StatusOK)
	var response model.RobustnessStatusResponse
	mustDecodeJSON(t, recorder, &response)
	var incident *model.RobustnessIncident
	for index := range response.Status.Incidents {
		if response.Status.Incidents[index].CheckName == "managed_postgres_runtime_ready" {
			incident = &response.Status.Incidents[index]
			break
		}
	}
	testkit.Requiref(t, incident != nil, "expected managed postgres runtime incident, got %+v", response.Status.Incidents)
	testkit.Requiref(t, incident.Severity == model.RobustnessSeverityDegraded, "expected degraded severity, got %+v", incident)
	testkit.Requiref(t, !(incident.Evidence["owner_app_id"] != dbApp.ID || incident.Evidence["storage_size"] != "5Gi"), "expected postgres evidence, got %+v", incident.Evidence)
	var storageIncident *model.RobustnessIncident
	for index := range response.Status.Incidents {
		if response.Status.Incidents[index].CheckName == "managed_postgres_storage_floor" {
			storageIncident = &response.Status.Incidents[index]
			break
		}
	}
	testkit.Requiref(t, storageIncident != nil, "expected managed postgres storage floor incident, got %+v", response.Status.Incidents)
	testkit.Requiref(t, !(storageIncident.Severity != model.RobustnessSeverityWarning || storageIncident.Evidence["storage_floor_gib"] != "20"), "expected storage warning evidence, got %+v", storageIncident)
	planRecorder := mustJSONRequest(t, server, http.MethodPost, "/v1/admin/robustness/incidents/"+incident.ID+"/repair-plan", platformAdminKey, nil, http.StatusOK)
	var planResponse model.RobustnessRepairPlanResponse
	mustDecodeJSON(t, planRecorder, &planResponse)
	testkit.Requiref(t, robustnessPlanHasCommand(planResponse.Plan, "fugue app db configure "+dbApp.ID+" --storage-size <larger-than-current> --wait"), "expected storage expansion command in repair plan, got %+v", planResponse.Plan.Actions)
}

func TestRobustnessDefersMountedFilesystemChecksForSuspendedPostgres(t *testing.T) {
	t.Parallel()
	storeState, server, _, platformAdminKey, app, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	configureRobustnessTestPreflight(t, server)
	raiseManagedTestCap(t, storeState, app.TenantID)
	dbApp := testkit.Must(storeState.CreateApp(app.TenantID, app.ProjectID, "suspended-database-app", "", model.AppSpec{Image: "ghcr.io/example/suspended-database-app:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared", Postgres: &model.AppPostgresSpec{RuntimeID: "runtime_managed_shared", Database: "app", User: "app", Password: "postgres-password-123", ServiceName: "suspended-database-app-postgres", StorageSize: "20Gi", StorageClassName: "fugue-postgres-rwo", Instances: 1}}))(t)
	testkit.Requiref(t, len(dbApp.BackingServices) == 1, "expected one suspended postgres service, got %+v", dbApp.BackingServices)
	serviceID := dbApp.BackingServices[0].ID
	zero := 0
	scaleDown := testkit.Must(storeState.CreateOperation(model.Operation{TenantID: app.TenantID, Type: model.OperationTypeScale, AppID: dbApp.ID, DesiredReplicas: &zero}))(t)
	testkit.NoErr(t, testkit.Err(storetest.Complete(storeState, scaleDown.ID, "", "disabled")), "complete scale-down operation")
	suspend := testkit.Must(storeState.CreateOperation(model.Operation{TenantID: app.TenantID, Type: model.OperationTypeDatabaseSuspend, AppID: dbApp.ID, ServiceID: serviceID}))(t)
	testkit.NoErr(t, testkit.Err(storetest.Complete(storeState, suspend.ID, "", "suspended")), "complete postgres suspension operation")
	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/admin/robustness/status", platformAdminKey, nil, http.StatusOK)
	var response model.RobustnessStatusResponse
	mustDecodeJSON(t, recorder, &response)
	for _, checkName := range []string{"managed_postgres_storage_floor", "managed_postgres_storage_headroom"} {
		var matched *model.RobustnessCheck
		for index := range response.Status.Checks {
			check := &response.Status.Checks[index]
			if check.Name == checkName && check.Evidence["service_id"] == serviceID {
				matched = check
				break
			}
		}
		testkit.Requiref(t, matched != nil, "expected suspended postgres check %q", checkName)
		testkit.Requiref(t, !(!matched.Pass || matched.Evidence["filesystem_observation_required"] != "false"), "suspended postgres check must explicitly defer mounted filesystem observation: %+v", matched)
		testkit.Requiref(t, !(checkName == "managed_postgres_storage_headroom" && matched.Severity != model.RobustnessSeverityInfo), "deferred suspended headroom check must be informational: %+v", matched)
	}
	for _, incident := range response.Status.Incidents {
		testkit.Requiref(t, !(incident.Evidence["service_id"] == serviceID && (incident.CheckName == "managed_postgres_storage_floor" || incident.CheckName == "managed_postgres_storage_headroom")), "intentional suspension must not create a mounted filesystem incident: %+v", incident)
	}
}

func TestEvaluateManagedPostgresStorageHealthUsesActualCapacityAndUsage(t *testing.T) {
	t.Parallel()
	used := int64(20 << 30)
	capacity := int64(28 << 30)
	available := int64(6 << 30)
	health := evaluateManagedPostgresStorageHealth("40Gi", 1, []persistentVolumeObservation{{ClaimKey: "tenant/demo-postgres-1", UsedBytes: &used, CapacityBytes: &capacity, AvailableBytes: &available}})
	testkit.Requiref(t, !(!health.CapacityObserved || health.CapacityConverged), "expected actual 28Gi capacity not to satisfy configured 40Gi: %+v", health)
	testkit.Requiref(t, !(!health.UsageObserved || !health.HeadroomHealthy), "expected recovered 20/28Gi filesystem to retain short-term headroom: %+v", health)
	firstCapacity := int64(44 << 30)
	firstUsed := int64(10 << 30)
	firstAvailable := int64(32 << 30)
	secondCapacity := int64(32 << 30)
	secondUsed := int64(10 << 30)
	secondAvailable := int64(20 << 30)
	health = evaluateManagedPostgresStorageHealth("40Gi", 2, []persistentVolumeObservation{{ClaimKey: "tenant/demo-postgres-1", UsedBytes: &firstUsed, CapacityBytes: &firstCapacity, AvailableBytes: &firstAvailable}, {ClaimKey: "tenant/demo-postgres-2", UsedBytes: &secondUsed, CapacityBytes: &secondCapacity, AvailableBytes: &secondAvailable}})
	testkit.Requiref(t, !(health.CapacityConverged || health.ProvisionedBytes != 80<<30 || health.RequiredCapacityBytes != 2*localpvsafety.MinimumFilesystemCapacityBytes(40<<30) || len(health.CapacityUnhealthyClaims) != 1 || health.CapacityUnhealthyClaims[0] != "tenant/demo-postgres-2"), "aggregate capacity must not hide one undersized instance volume: %+v", health)
	capacity = 40 << 30
	used = 10 << 30
	available = 1 << 30
	health = evaluateManagedPostgresStorageHealth("40Gi", 1, []persistentVolumeObservation{{ClaimKey: "tenant/demo-postgres-1", UsedBytes: &used, CapacityBytes: &capacity, AvailableBytes: &available}})
	testkit.Requiref(t, !(!health.CapacityConverged || !health.UsageObserved || health.HeadroomHealthy), "actual one GiB available must fail headroom even at low reported usage: %+v", health)
	capacity = 28 << 30
	used = capacity
	available = 0
	health = evaluateManagedPostgresStorageHealth("20Gi", 1, []persistentVolumeObservation{{ClaimKey: "tenant/demo-postgres-1", UsedBytes: &used, CapacityBytes: &capacity, AvailableBytes: &available}})
	testkit.Requiref(t, !(!health.CapacityConverged || health.HeadroomHealthy), "expected a converged but full filesystem to fail headroom: %+v", health)
	health = evaluateManagedPostgresStorageHealth("20Gi", 1, nil)
	testkit.Requiref(t, !(health.CapacityObserved || health.CapacityConverged || health.HeadroomHealthy), "unknown actual capacity must fail closed: %+v", health)
	health = evaluateManagedPostgresStorageHealth("20Gi", 1, []persistentVolumeObservation{{ClaimKey: "tenant/demo-postgres-1", UsedBytes: &used, CapacityBytes: &capacity}})
	testkit.Requiref(t, !(!health.CapacityConverged || health.UsageObserved || health.HeadroomHealthy), "missing per-volume available bytes must fail headroom closed: %+v", health)
}

func TestRobustnessLocalPVChecksFailOnStaleAndLowCapacityInventory(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, time.July, 27, 8, 0, 0, 0, time.UTC)
	checks := robustnessLocalPVInventoryChecks(now, model.LocalPVInventory{ClusterNodeName: "worker-1", VGName: "fugue-vg", PVSizeBytes: 96 << 30, PVFreeBytes: 1 << 30, ObservedAt: now.Add(-25 * 24 * time.Hour)}, true, "worker-1", "updater-1")
	testkit.Requiref(t, len(checks) == 2, "expected freshness and capacity checks, got %+v", checks)
	testkit.Requiref(t, !(checks[0].Name != "localpv_inventory_freshness" || checks[0].Pass), "expected stale inventory failure, got %+v", checks[0])
	testkit.Requiref(t, !(checks[1].Name != "localpv_capacity_headroom" || checks[1].Pass), "expected LocalPV headroom failure, got %+v", checks[1])
	incidents := robustnessIncidentsFromChecks(checks, now)
	testkit.Requiref(t, !(len(incidents) != 2 || incidents[0].CheckName == "" || incidents[1].CheckName == ""), "expected stale and low-capacity LocalPV incidents, got %+v", incidents)
}

func TestRobustnessLocalPVChecksDoNotInventCapacityForNodeWithoutLocalPV(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, time.July, 27, 8, 0, 0, 0, time.UTC)
	checks := robustnessLocalPVInventoryChecks(now, model.LocalPVInventory{ClusterNodeName: "edge-without-localpv", VGName: "fugue-vg", ImagePath: "/var/lib/fugue/lvm-localpv/fugue-vg.img", ImageSizeBytes: 32 << 30, ObservedAt: now, UnsafeReasons: []string{"loop_device_missing", "lvm_tools_unavailable_or_vg_missing"}}, true, "edge-without-localpv", "updater-edge")
	testkit.Requiref(t, !(len(checks) != 1 || checks[0].Name != "localpv_inventory_freshness" || !checks[0].Pass), "an intentional no-LocalPV node should report freshness without a fabricated capacity incident: %+v", checks)
}

func TestRobustnessMetricsExposeGuardiansGenerationAndRepairEvents(t *testing.T) {
	t.Parallel()
	storeState, server, _, _, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	now := time.Now().UTC()
	testkit.NoErr(t, recordActiveEdgeHeartbeatForAPITest(t, storeState, model.EdgeNode{ID: "edge-us-1", EdgeGroupID: "edge-group-country-us", Status: model.EdgeHealthHealthy, Healthy: true, RouteBundleVersion: "routegen_live", ServingGeneration: "routegen_live", LKGGeneration: "routegen_live", LastHeartbeatAt: &now}), "record edge heartbeat")
	testkit.NoErr(t, testkit.Err(storeState.UpdateDNSHeartbeat(model.DNSNode{ID: "dns-us-1", EdgeGroupID: "edge-group-country-us", Status: model.EdgeHealthDegraded, Healthy: true, PublicIPv4: "198.51.100.10", Zone: "fugue.pro", DNSBundleVersion: "dnsgen_new", ServingGeneration: "dnsgen_lkg", LKGGeneration: "dnsgen_lkg", CacheStatus: "serving-lkg", LastHeartbeatAt: &now})), "record dns heartbeat")
	testkit.NoErr(t, storeState.AppendAuditEvent(model.AuditEvent{Action: "robustness.repair.dry_run", TargetType: "robustness_incident", TargetID: "robust_test", CreatedAt: now}), "append audit event")
	recorder := httptest.NewRecorder()
	mustNoErr(t, server.refreshMetrics(context.Background()))
	server.MetricsHandler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := recorder.Body.String()
	testkit.ContainsAll(t, body, `fugue_robustness_guardian_enabled{guardian="route-dns"} 1.000000`, `fugue_robustness_node_generation_drift_seconds`, `fugue_robustness_lkg_serving{edge_group_id="edge-group-country-us",kind="dns",node_id="dns-us-1",zone="fugue.pro"} 1.000000`, `fugue_robustness_repair_events_total{outcome="dry_run"} 1.000000`, `fugue_robustness_backup_last_success_age_seconds`)
}

func TestRobustnessGenerationDriftIsScopedByEdgeGroupAndDNSZone(t *testing.T) {
	t.Parallel()
	edgeExpected := mostCommonNonEmptyEdgeRouteGenerationByGroup([]model.EdgeNode{{ID: "edge-us-1", EdgeGroupID: "edge-group-country-us", RouteBundleVersion: "routegen_us"}, {ID: "edge-de-1", EdgeGroupID: "edge-group-country-de", RouteBundleVersion: "routegen_de"}})
	testkit.Requiref(t, !(edgeExpected["edge-group-country-us"] != "routegen_us" || edgeExpected["edge-group-country-de"] != "routegen_de"), "expected route generations to be scoped by edge group, got %+v", edgeExpected)
	testkit.Equal(t, robustnessGenerationDriftMessage("edge", "edge-de-1", edgeExpected["edge-group-country-de"], "routegen_de"), "", "expected no drift for group-local edge generation, got")
	dnsNodes := []model.DNSNode{{ID: "dns-us-fugue", EdgeGroupID: "edge-group-country-us", Zone: "fugue.pro", DNSBundleVersion: "dnsgen_us_fugue"}, {ID: "dns-us-oaix", EdgeGroupID: "edge-group-country-us", Zone: "oaix.cc", DNSBundleVersion: "dnsgen_us_oaix"}, {ID: "dns-de-fugue", EdgeGroupID: "edge-group-country-de", Zone: "fugue.pro", DNSBundleVersion: "dnsgen_de_fugue"}}
	dnsExpected := mostCommonNonEmptyDNSGenerationByScope(dnsNodes)
	testkit.Requiref(t, !(dnsExpected[dnsGenerationScopeKey(dnsNodes[0])] != "dnsgen_us_fugue" || dnsExpected[dnsGenerationScopeKey(dnsNodes[1])] != "dnsgen_us_oaix" || dnsExpected[dnsGenerationScopeKey(dnsNodes[2])] != "dnsgen_de_fugue"), "expected DNS generations to be scoped by edge group and zone, got %+v", dnsExpected)
	testkit.Equal(t, robustnessGenerationDriftMessage("dns", dnsNodes[1].ID, dnsExpected[dnsGenerationScopeKey(dnsNodes[1])], dnsNodes[1].DNSBundleVersion), "", "expected no drift across independent DNS zones in one edge group, got")
	replicatedScope := []model.DNSNode{{ID: "dns-us-fugue-a", EdgeGroupID: "edge-group-country-us", Zone: "fugue.pro", DNSBundleVersion: "dnsgen_current"}, {ID: "dns-us-fugue-b", EdgeGroupID: "edge-group-country-us", Zone: "fugue.pro", DNSBundleVersion: "dnsgen_current"}, {ID: "dns-us-fugue-stale", EdgeGroupID: "edge-group-country-us", Zone: "fugue.pro", DNSBundleVersion: "dnsgen_stale"}}
	replicatedExpected := mostCommonNonEmptyDNSGenerationByScope(replicatedScope)
	testkit.Equal(t, replicatedExpected[dnsGenerationScopeKey(replicatedScope[0])], "dnsgen_current")
	if msg := robustnessGenerationDriftMessage("dns", replicatedScope[2].ID, replicatedExpected[dnsGenerationScopeKey(replicatedScope[2])], replicatedScope[2].DNSBundleVersion); msg == "" {
		t.Fatal("expected stale generation within the same DNS zone to remain detectable")
	}
}

func TestRobustnessRepairPlanIsReadOnlyUntilSafeAutomationExists(t *testing.T) {
	t.Parallel()
	_, server, _, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	configureRobustnessTestPreflight(t, server)
	list := mustJSONRequest(t, server, http.MethodGet, "/v1/admin/robustness/incidents", platformAdminKey, nil, http.StatusOK)
	var listResponse model.RobustnessIncidentListResponse
	mustDecodeJSON(t, list, &listResponse)
	testkit.Requiref(t, len(listResponse.Incidents) != 0, "expected at least one robustness incident")
	incidentID := listResponse.Incidents[0].ID
	planRecorder := mustJSONRequest(t, server, http.MethodPost, "/v1/admin/robustness/incidents/"+incidentID+"/repair-plan", platformAdminKey, nil, http.StatusOK)
	var planResponse model.RobustnessRepairPlanResponse
	mustDecodeJSON(t, planRecorder, &planResponse)
	testkit.Requiref(t, !(planResponse.Plan.Safe || planResponse.Plan.Status != model.RobustnessRepairPlanStatusManualActionRequired), "expected read-only manual repair plan, got %+v", planResponse.Plan)
	runRecorder := mustJSONRequest(t, server, http.MethodPost, "/v1/admin/robustness/incidents/"+incidentID+"/repair", platformAdminKey, model.RobustnessRepairRequest{DryRun: false}, http.StatusConflict)
	testkit.Requiref(t, strings.Contains(runRecorder.Body.String(), "registered safety contract"), "expected missing safety contract rejection, got body=%s", runRecorder.Body.String())
}

func configureRobustnessTestPreflight(t *testing.T, server *Server) {
	t.Helper()
	kubeServer := newDNSPreflightKubeServer(t, []string{})
	t.Cleanup(kubeServer.Close)
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{client: kubeServer.Client(), baseURL: kubeServer.URL, bearerToken: "test-token"}, nil
	}
	server.dnsDelegationProbe = func(_ context.Context, node model.DNSNode, _, _ string) dnsDelegationProbeResult {
		return dnsDelegationProbeResult{UDP53Reachable: true, TCP53Reachable: true, ProbeAnswers: []string{node.PublicIPv4}}
	}
	server.dnsParentNSLookup = func(_ context.Context, _ string) ([]string, error) { return []string{"ns1.example.net."}, nil }
}

func hasRobustnessCheck(checks []model.RobustnessCheck, name string) bool {
	for _, check := range checks {
		if check.Name == name {
			return true
		}
	}
	return false
}

func robustnessPlanHasCommand(plan model.RobustnessRepairPlan, command string) bool {
	for _, action := range plan.Actions {
		if action.Command == command {
			return true
		}
	}
	return false
}

func TestRobustnessReadsOneDNSBatchPerRequest(t *testing.T) {
	state, s, _, admin, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	configureRobustnessTestPreflight(t, s)
	now := time.Now().UTC()
	_, err := state.UpdateDNSHeartbeat(model.DNSNode{ID: "dns-a", EdgeGroupID: "edge-group-a", Zone: "example.test", PublicIPv4: "192.0.2.10", Healthy: true, Status: model.EdgeHealthHealthy, LastSeenAt: &now})
	mustNoErr(t, err)
	seedVerifiedDNSDelegationFixture(t, s, "example.test")
	for _, path := range []string{"/v1/admin/robustness/status", "/v1/admin/robustness/status?subject=app.example.test"} {
		before := assignmentReadStageCounts(t, s)
		recorder := mustJSONRequest(t, s, http.MethodGet, path, admin, nil, http.StatusOK)
		var response model.RobustnessStatusResponse
		mustDecodeJSON(t, recorder, &response)
		after := assignmentReadStageCounts(t, s)
		if count := after["node-policy"] - before["node-policy"]; count != 1 {
			t.Fatalf("%s read node policies %d times, want one shared discovery inventory", path, count)
		}
		if count := after["dns-serving-facts"] - before["dns-serving-facts"]; count != 1 {
			t.Fatalf("%s fetched %d DNS batches, want one independent batch", path, count)
		}
		if len(response.Status.DNS.Nodes) != 1 {
			t.Fatalf("expected one declared DNS node, got %+v", response.Status.DNS.Checks)
		}
		var invariant *model.DNSDelegationPreflightCheck
		for i := range response.Status.DNS.Checks {
			if response.Status.DNS.Checks[i].Name == "route_dns_invariant" {
				invariant = &response.Status.DNS.Checks[i]
			}
		}
		if invariant == nil {
			t.Fatal("missing signed traffic invariant")
		}
		for _, check := range response.Status.Checks {
			if strings.HasPrefix(check.Name, "generated_artifact_edge_") && (check.Pass != invariant.Pass || !check.Pass && check.Message != invariant.Message) {
				t.Fatalf("preflight and generated artifact verdicts disagree: %+v %+v", invariant, check)
			}
		}
	}
}
