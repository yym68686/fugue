package store

import (
	"context"
	"database/sql"
	"fmt"
	"fugue/internal/model"
	"fugue/internal/projectrouting"
	"fugue/internal/store/internal/appmailpg"
	"fugue/internal/store/internal/apprelease"
	"fugue/internal/store/internal/projectroutepg"
	"sort"
	"time"
)

// RouteBusinessSnapshot is a detached, consistent read of the business inputs
// needed by route migration. Kubernetes observations are captured separately.
type RouteBusinessSnapshot struct {
	SiteVerifications       []SiteVerification             `json:"site_verifications,omitempty"`
	StaticEdgeRegistrations []model.StaticEdgeRegistration `json:"static_edge_registrations,omitempty"`
	MailPlatformConfig      *model.MailPlatformConfig      `json:"mail_platform_config,omitempty"`
	AppMailBindings         []model.AppMailBinding         `json:"app_mail_bindings,omitempty"`
	ACMEChallenges          []model.DNSACMEChallenge       `json:"acme_challenges"`
	CapturedAt              time.Time                      `json:"captured_at"`
	Revision                string                         `json:"revision"`
	Apps                    []model.App                    `json:"apps"`
	Operations              []RouteBusinessOperation       `json:"operations,omitempty"`
	Domains                 []model.AppDomain              `json:"domains"`
	SharedCertificateHosts  []string                       `json:"shared_certificate_hosts,omitempty"`
	RouteTables             []model.ProjectRouteTable      `json:"route_tables"`
	Runtimes                []model.Runtime                `json:"runtimes"`
	RoutePolicies           []model.EdgeRoutePolicy        `json:"route_policies"`
	Releases                []model.AppRelease             `json:"releases"`
	TrafficPolicies         []model.AppTrafficPolicy       `json:"traffic_policies"`
	HostedZones             []model.HostedZone             `json:"hosted_zones"`
	DNSRecords              []model.DNSRecord              `json:"dns_records"`
}

// RouteBusinessOperation carries lifecycle identity only, never executable
// payloads. App phase can be updated by runtime observation before the current
// deploy commits, so serving handoffs need the operation in the same snapshot.
type RouteBusinessOperation struct {
	ID          string     `json:"id"`
	TenantID    string     `json:"tenant_id"`
	AppID       string     `json:"app_id"`
	Type        string     `json:"type"`
	Status      string     `json:"status"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`
}

func (op RouteBusinessOperation) ActiveDeploy() bool {
	return op.Type == model.OperationTypeDeploy && (op.Status == model.OperationStatusPending || op.Status == model.OperationStatusRunning || op.Status == model.OperationStatusWaitingAgent)
}

// SyncedStableRelease ties the system's sticky policy actor to the release
// promoted by this exact deployment. The release promotion and operation
// completion use the same event time, including with older store writers
// that restamp policy.UpdatedAt after validating the update.
func (op RouteBusinessOperation) SyncedStableRelease(p model.AppTrafficPolicy, r model.AppRelease) bool {
	return op.Type == model.OperationTypeDeploy && op.Status == model.OperationStatusCompleted &&
		op.AppID == p.AppID && op.TenantID == p.TenantID && op.CompletedAt != nil && !op.CompletedAt.IsZero() &&
		p.UpdatedByType == model.ActorTypeSystem && p.UpdatedByID == apprelease.StableSyncActorID && !p.UpdatedAt.Before(*op.CompletedAt) &&
		r.ID != "" && r.ID == p.StableReleaseID && r.AppID == op.AppID && r.TenantID == op.TenantID &&
		r.Role == model.AppReleaseRoleStable && r.Status == model.AppReleaseStatusServing &&
		r.PromotedAt != nil && op.CompletedAt.Equal(*r.PromotedAt)
}

func (s *Store) CaptureRouteBusinessSnapshot(ctx context.Context) (RouteBusinessSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return RouteBusinessSnapshot{}, err
	}
	return s.pgCaptureRouteBusinessSnapshot(ctx)
}

func (snapshot *RouteBusinessSnapshot) normalize() {
	sort.Slice(snapshot.StaticEdgeRegistrations, func(i, j int) bool {
		return snapshot.StaticEdgeRegistrations[i].ID < snapshot.StaticEdgeRegistrations[j].ID
	})
	sort.Slice(snapshot.AppMailBindings, func(i, j int) bool { return snapshot.AppMailBindings[i].AppID < snapshot.AppMailBindings[j].AppID })
	for i := range snapshot.ACMEChallenges {
		normalizeDNSACMEChallengeForRead(&snapshot.ACMEChallenges[i])
	}
	sortDNSACMEChallenges(snapshot.ACMEChallenges)
	apps := make([]model.App, 0, len(snapshot.Apps))
	for _, app := range snapshot.Apps {
		normalizeAppStatusForRead(&app)
		if isDeletedApp(app) {
			continue
		}
		app.Bindings = nil
		app.BackingServices = nil
		apps = append(apps, routeBusinessAppProjection(app))
	}
	snapshot.Apps = apps
	currentOperations := make(map[string]model.App, len(apps))
	for _, app := range apps {
		if app.Status.LastOperationID != "" {
			currentOperations[app.Status.LastOperationID] = app
		}
	}
	policies := make(map[string]model.AppTrafficPolicy, len(snapshot.TrafficPolicies))
	for _, policy := range snapshot.TrafficPolicies {
		policies[policy.TenantID+"\x00"+policy.AppID] = policy
	}
	stableReleases := make(map[string]model.AppRelease, len(policies))
	for _, r := range snapshot.Releases {
		if r.Role == model.AppReleaseRoleStable && r.ID == policies[r.TenantID+"\x00"+r.AppID].StableReleaseID {
			stableReleases[r.ID] = r
		}
	}
	operations := make([]RouteBusinessOperation, 0)
	for _, op := range snapshot.Operations {
		app, ok := currentOperations[op.ID]
		policy := policies[op.TenantID+"\x00"+op.AppID]
		if ok && op.AppID == app.ID && op.TenantID == app.TenantID && (op.ActiveDeploy() || op.SyncedStableRelease(policy, stableReleases[policy.StableReleaseID])) {
			operations = append(operations, op)
		}
	}
	snapshot.Operations = operations
	sort.Slice(snapshot.Operations, func(i, j int) bool { return snapshot.Operations[i].ID < snapshot.Operations[j].ID })
	domains := make([]model.AppDomain, 0, len(snapshot.Domains))
	for _, domain := range snapshot.Domains {
		if domain.Status == model.AppDomainStatusVerified {
			domains = append(domains, domain)
		}
	}
	snapshot.Domains = domains
	sort.Slice(snapshot.Apps, func(i, j int) bool { return snapshot.Apps[i].ID < snapshot.Apps[j].ID })
	sort.Slice(snapshot.Domains, func(i, j int) bool { return snapshot.Domains[i].Hostname < snapshot.Domains[j].Hostname })
	sort.Slice(snapshot.Runtimes, func(i, j int) bool { return snapshot.Runtimes[i].ID < snapshot.Runtimes[j].ID })
	projectrouting.SortTables(snapshot.RouteTables)
	sortEdgeRoutePolicies(snapshot.RoutePolicies)
	for i := range snapshot.RoutePolicies {
		snapshot.RoutePolicies[i].ExclusionLifecycle = model.EdgeRoutePolicyExclusionLifecycleAt(snapshot.RoutePolicies[i], snapshot.CapturedAt)
	}
	for i := range snapshot.Releases {
		snapshot.Releases[i].SpecSnapshot = apprelease.RouteSpec(snapshot.Releases[i].SpecSnapshot)
	}
	sort.Slice(snapshot.Releases, func(i, j int) bool { return snapshot.Releases[i].ID < snapshot.Releases[j].ID })
	sort.Slice(snapshot.TrafficPolicies, func(i, j int) bool { return snapshot.TrafficPolicies[i].AppID < snapshot.TrafficPolicies[j].AppID })
	// Keep tombstones in the migration snapshot to distinguish deleted zones
	// from genuinely orphaned records. Projection decides serving eligibility.
	for i := range snapshot.HostedZones {
		snapshot.HostedZones[i] = normalizeHostedZoneForRead(snapshot.HostedZones[i])
	}
	sort.Slice(snapshot.HostedZones, func(i, j int) bool { return snapshot.HostedZones[i].ID < snapshot.HostedZones[j].ID })
	for i := range snapshot.DNSRecords {
		snapshot.DNSRecords[i] = normalizeDNSRecordForRead(snapshot.DNSRecords[i])
	}
	snapshot.DNSRecords = filterAndSortDNSRecords(snapshot.DNSRecords)
}

// Compiler snapshots describe route intent and runtime identity, not workload
// execution. Keep Env: it carries the app-scoped request-body policy envelope.
// This detached read view must never be persisted as the application's spec.
func routeBusinessAppProjection(app model.App) model.App {
	app.Spec.Files = nil
	app.Spec.GeneratedEnv = nil
	app.Spec.Command = nil
	app.Spec.Args = nil
	app.Spec.ComposeRuntime = nil
	return app
}

func filterAndSortDNSRecords(records []model.DNSRecord) []model.DNSRecord {
	out := records[:0]
	for _, record := range records {
		if record.Status == model.DNSRecordStatusDisabled || record.Status == model.DNSRecordStatusConflict {
			continue
		}
		out = append(out, record)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].FQDN+"\x00"+out[i].Type+"\x00"+out[i].Source+"\x00"+out[i].SourceRefID < out[j].FQDN+"\x00"+out[j].Type+"\x00"+out[j].Source+"\x00"+out[j].SourceRefID
	})
	return out
}

func (s *Store) pgCaptureRouteBusinessSnapshot(parent context.Context) (RouteBusinessSnapshot, error) {
	ctx, cancel := context.WithTimeout(parent, 15*time.Second)
	defer cancel()
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return RouteBusinessSnapshot{}, err
	}
	defer tx.Rollback()
	snapshot, err := readRouteBusinessSnapshotTx(ctx, tx)
	if err != nil {
		return RouteBusinessSnapshot{}, err
	}
	if err = tx.Commit(); err != nil {
		return RouteBusinessSnapshot{}, err
	}
	snapshot.normalize()
	return snapshot, nil
}

// RouteServingIdentity is only a fence for a negative runtime observation.
// It cannot establish workload readiness or authorize a serving target.
type RouteServingIdentity = apprelease.RouteServingIdentity

// ChangedRouteServingIdentity rechecks narrowly scoped business identities
// after a separate Kubernetes read. It never substitutes new rows into the
// frozen route snapshot.
func (s *Store) ChangedRouteServingIdentity(ctx context.Context, expected []RouteServingIdentity) (string, error) {
	if len(expected) == 0 {
		return "", nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return apprelease.ChangedRouteServingIdentity(ctx, s.db, expected)
}

func readRouteBusinessSnapshotTx(ctx context.Context, tx *sql.Tx) (RouteBusinessSnapshot, error) {
	var out RouteBusinessSnapshot
	// This first read fixes the MVCC snapshot and policy evaluation time.
	if err := tx.QueryRowContext(ctx, `SELECT transaction_timestamp(), pg_current_snapshot()::text`).Scan(&out.CapturedAt, &out.Revision); err != nil {
		return out, err
	}
	out.Revision = "postgres:" + out.Revision
	var err error
	out.StaticEdgeRegistrations, err = readRouteBusinessRows(ctx, tx, `SELECT `+staticEdgeRegistrationSelectColumns+` FROM fugue_static_edge_registrations`, func(row sqlScanner) (model.StaticEdgeRegistration, error) { return scanStaticEdgeRegistration(row) })
	if err != nil {
		return out, fmt.Errorf("capture static edge registrations: %w", err)
	}
	out.SiteVerifications, err = readRouteBusinessRows(ctx, tx, "SELECT "+siteColumns+" FROM fugue_site_verifications WHERE withdrawn_at IS NULL ORDER BY hostname,id", scanSiteVerification)
	if err != nil {
		return out, fmt.Errorf("capture site verifications: %w", err)
	}
	out.Apps, err = readRouteBusinessRows(ctx, tx, `SELECT `+routeBusinessAppSelectColumns+` FROM fugue_apps WHERE `+appVisiblePhasePredicate, scanApp)
	if err != nil {
		return out, fmt.Errorf("capture route apps: %w", err)
	}
	out.Operations, err = readRouteBusinessRows(ctx, tx, `SELECT o.id, o.tenant_id, o.app_id, o.type, o.status, o.completed_at
FROM fugue_operations o JOIN fugue_apps a ON a.id=o.app_id AND a.tenant_id=o.tenant_id AND a.status_json->>'last_operation_id'=o.id
WHERE o.type='deploy' AND o.status IN ('pending','running','waiting-agent','completed')`, func(row sqlScanner) (RouteBusinessOperation, error) {
		var op RouteBusinessOperation
		err := row.Scan(&op.ID, &op.TenantID, &op.AppID, &op.Type, &op.Status, &op.CompletedAt)
		return op, err
	})
	if err != nil {
		return out, fmt.Errorf("capture route deployment operations: %w", err)
	}
	out.Domains, err = readRouteBusinessRows(ctx, tx, `SELECT hostname, tenant_id, app_id, status, dns_mode, dns_zone_id, dns_record_id, dns_record_source, dns_status, dns_record_kind, tls_status, verification_txt_name, verification_txt_value, route_target, last_message, dns_last_message, tls_last_message, last_checked_at, dns_last_checked_at, verified_at, tls_last_checked_at, tls_ready_at, created_at, updated_at FROM fugue_app_domains WHERE status='verified'`, scanAppDomain)
	if err != nil {
		return out, fmt.Errorf("capture route domains: %w", err)
	}
	// Capture durable certificate ownership in the same view as the binding.
	// Expiry and health are separate serving checks. Never load PEM into this snapshot.
	out.SharedCertificateHosts, err = readRouteBusinessRows(ctx, tx, `SELECT d.hostname
 FROM fugue_app_domains d JOIN fugue_edge_tls_certificates c USING (hostname, tenant_id, app_id)
 WHERE d.status='verified' ORDER BY d.hostname`, func(row sqlScanner) (string, error) {
		var host string
		err := row.Scan(&host)
		return host, err
	})
	if err != nil {
		return out, fmt.Errorf("capture shared certificate ownership: %w", err)
	}
	out.RouteTables, err = projectroutepg.ListTx(ctx, tx)
	if err != nil {
		return out, fmt.Errorf("capture project route tables: %w", err)
	}
	out.Runtimes, err = readRouteBusinessRows(ctx, tx, `SELECT id, tenant_id, name, machine_name, type, access_mode, public_offer_json, pool_mode, connection_mode, status, endpoint, labels_json, node_key_id, cluster_node_name, fingerprint_prefix, fingerprint_hash, agent_key_prefix, agent_key_hash, last_seen_at, last_heartbeat_at, created_at, updated_at FROM fugue_runtimes`, scanRuntime)
	if err != nil {
		return out, fmt.Errorf("capture route runtimes: %w", err)
	}
	out.RoutePolicies, err = readRouteBusinessRows(ctx, tx, `SELECT `+edgeRoutePolicySelectColumns+` FROM fugue_edge_route_policies`, scanEdgeRoutePolicy)
	if err != nil {
		return out, fmt.Errorf("capture route policies: %w", err)
	}
	out.Releases, err = apprelease.RouteReleases(ctx, tx)
	if err != nil {
		return out, fmt.Errorf("capture route releases: %w", err)
	}
	out.TrafficPolicies, err = apprelease.RouteTrafficPolicies(ctx, tx)
	if err != nil {
		return out, fmt.Errorf("capture traffic policies: %w", err)
	}
	out.HostedZones, err = readRouteBusinessRows(ctx, tx, hostedZoneSelect(), scanHostedZone)
	if err != nil {
		return out, fmt.Errorf("capture hosted dns zones: %w", err)
	}
	out.DNSRecords, err = readRouteBusinessRows(ctx, tx, dnsRecordSelect()+` WHERE status NOT IN ('disabled', 'conflict')`, scanDNSRecord)
	if err != nil {
		return out, fmt.Errorf("capture hosted dns records: %w", err)
	}
	out.ACMEChallenges, err = readRouteBusinessRows(ctx, tx, `SELECT id, zone, name, value, ttl, owner, created_by, expires_at, created_at, updated_at FROM fugue_dns_acme_challenges`, scanDNSACMEChallenge)
	if err != nil {
		return out, fmt.Errorf("capture ACME challenges: %w", err)
	}
	out.MailPlatformConfig, out.AppMailBindings, err = appmailpg.ReadRouteSnapshot(ctx, tx)
	return out, err
}

// Omit executable payloads before transfer. All rows and route-affecting fields
// (including Env) remain in the same repeatable-read transaction. Preserve
// non-object JSON for the existing decoder instead of masking malformed specs.
const routeBusinessAppSelectColumns = `id, tenant_id, project_id, name, description, source_json, route_json,
CASE WHEN jsonb_typeof(spec_json)='object' THEN spec_json - ARRAY['files','generated_env','command','args'] ELSE spec_json END AS spec_json,
status_json, created_at, updated_at`

func readRouteBusinessRows[T any](ctx context.Context, tx interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, query string, scan func(sqlScanner) (T, error), args ...any) ([]T, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	values := make([]T, 0)
	for rows.Next() {
		value, err := scan(rows)
		if err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	return values, rows.Err()
}
