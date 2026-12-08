package store

import (
	"context"
	"database/sql"
	"fmt"
	"fugue/internal/edgetopology"
	"fugue/internal/model"
	runtimepkg "fugue/internal/runtime"
	"sort"
	"strings"
	"time"
)

type AppSSHUpdate struct {
	Enabled            bool
	TargetPort         int
	User               string
	AuthorizedKeyIDs   []string
	AuthorizedKeys     []string
	AllowTCPForwarding bool
	Hostname           string
	PublicPortStart    int
	PublicPortEnd      int
}

type AppSSHRouteOptions struct {
	EdgeID      string
	EdgeGroupID string
}

func (s *Store) ListSSHKeys(tenantID string, platformAdmin bool) ([]model.SSHKey, error) {
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) ([]model.SSHKey, error) {

		query := sshKeySelectColumns
		args := make([]any, 0, 1)
		if !platformAdmin {
			query += ` WHERE tenant_id = $1`
			args = append(args, tenantID)
		}
		query += ` ORDER BY created_at ASC`

		rows, err := s.db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, fmt.Errorf("list ssh keys: %w", err)
		}
		defer rows.Close()

		keys := make([]model.SSHKey, 0)
		for rows.Next() {
			key, err := scanSSHKey(rows)
			if err != nil {
				return nil, err
			}
			keys = append(keys, key)
		}
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("iterate ssh keys: %w", err)
		}
		return keys, nil
	})
}

func (s *Store) GetSSHKey(id string) (model.SSHKey, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return model.SSHKey{}, ErrInvalidInput
	}
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.SSHKey, error) {

		key, err := scanSSHKey(s.db.QueryRowContext(ctx, sshKeySelectColumns+` WHERE id = $1`, id))
		if err != nil {
			return model.SSHKey{}, mapDBErr(err)
		}
		return key, nil
	})
}

func (s *Store) CreateSSHKey(tenantID, label, publicKey string) (model.SSHKey, error) {
	tenantID = strings.TrimSpace(tenantID)
	label = strings.TrimSpace(label)
	if label == "" {
		label = "default"
	}
	normalizedKey, err := model.NormalizeSSHPublicKey(publicKey)
	if err != nil {
		return model.SSHKey{}, ErrInvalidInput
	}
	fingerprint, err := model.SSHPublicKeyFingerprint(normalizedKey)
	if err != nil {
		return model.SSHKey{}, ErrInvalidInput
	}
	if tenantID == "" {
		return model.SSHKey{}, ErrInvalidInput
	}
	return s.pgCreateSSHKey(tenantID, label, normalizedKey, fingerprint)
}

func (s *Store) DeleteSSHKey(id string) (model.SSHKey, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return model.SSHKey{}, ErrInvalidInput
	}
	return withTxValue(s, 15*time.Second, func(ctx context.Context, tx *sql.Tx) (model.SSHKey, error) {

		key, err := scanSSHKey(tx.QueryRowContext(ctx, sshKeySelectColumns+` WHERE id = $1 FOR UPDATE`, id))
		if err != nil {
			return model.SSHKey{}, mapDBErr(err)
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM fugue_ssh_keys WHERE id = $1`, id); err != nil {
			return model.SSHKey{}, fmt.Errorf("delete ssh key %s: %w", id, err)
		}

		rows, err := tx.QueryContext(ctx, `
SELECT id, tenant_id, project_id, name, description, source_json, route_json, spec_json, status_json, created_at, updated_at
FROM fugue_apps
WHERE tenant_id = $1
FOR UPDATE
`, key.TenantID)
		if err != nil {
			return model.SSHKey{}, fmt.Errorf("list apps for ssh key cleanup: %w", err)
		}
		apps := make([]model.App, 0)
		for rows.Next() {
			app, err := scanApp(rows)
			if err != nil {
				rows.Close()
				return model.SSHKey{}, err
			}
			apps = append(apps, app)
		}
		if err := rows.Close(); err != nil {
			return model.SSHKey{}, fmt.Errorf("close apps for ssh key cleanup: %w", err)
		}
		if err := rows.Err(); err != nil {
			return model.SSHKey{}, fmt.Errorf("iterate apps for ssh key cleanup: %w", err)
		}
		for _, app := range apps {
			if app.Spec.SSH == nil {
				continue
			}
			before := len(app.Spec.SSH.AuthorizedKeyIDs)
			app.Spec.SSH.AuthorizedKeyIDs = removeStringValue(app.Spec.SSH.AuthorizedKeyIDs, id)
			app.Spec.SSH = model.NormalizeAppSSHSpec(app.Spec.SSH)
			if before != len(app.Spec.SSH.AuthorizedKeyIDs) {
				app.UpdatedAt = time.Now().UTC()
				if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
					return model.SSHKey{}, err
				}
			}
		}

		return key, nil
	})
}

func (s *Store) GetAppSSHEndpoint(appID string) (model.AppSSHEndpoint, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return model.AppSSHEndpoint{}, ErrInvalidInput
	}
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.AppSSHEndpoint, error) {

		endpoint, err := scanAppSSHEndpoint(s.db.QueryRowContext(ctx, appSSHEndpointSelectColumns+` WHERE app_id = $1`, appID))
		if err != nil {
			return model.AppSSHEndpoint{}, mapDBErr(err)
		}
		return normalizeAppSSHEndpointForRead(endpoint), nil
	})
}

func (s *Store) UpsertAppSSHConfig(appID string, update AppSSHUpdate) (model.App, model.AppSSHEndpoint, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return model.App{}, model.AppSSHEndpoint{}, ErrInvalidInput
	}
	update = normalizeAppSSHUpdate(update)
	if !update.Enabled {
		return s.DisableAppSSH(appID)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.App{}, model.AppSSHEndpoint{}, fmt.Errorf("begin upsert app ssh transaction: %w", err)
	}
	defer tx.Rollback()

	app, err := s.pgGetAppTx(ctx, tx, appID, true)
	if err != nil {
		return model.App{}, model.AppSSHEndpoint{}, mapDBErr(err)
	}
	if isDeletedApp(app) {
		return model.App{}, model.AppSSHEndpoint{}, ErrNotFound
	}
	if err := s.pgValidateSSHKeysTx(ctx, tx, app.TenantID, update.AuthorizedKeyIDs); err != nil {
		return model.App{}, model.AppSSHEndpoint{}, err
	}
	authorizedKeys, err := s.pgResolveAppSSHAuthorizedKeysTx(ctx, tx, app.TenantID, update.AuthorizedKeyIDs, update.AuthorizedKeys)
	if err != nil {
		return model.App{}, model.AppSSHEndpoint{}, err
	}

	runtimeObj, runtimeFound, err := s.pgRuntimeByIDTx(ctx, tx, app.Spec.RuntimeID)
	if err != nil {
		return model.App{}, model.AppSSHEndpoint{}, err
	}
	status := model.AppSSHEndpointStatusPending
	statusReason := ""
	runtimeType := ""
	edgeGroupID := ""
	if runtimeFound {
		runtimeType = runtimeObj.Type
		edgeGroupID = edgeGroupIDForRuntime(runtimeObj)
		if runtimeObj.Type == model.RuntimeTypeExternalOwned {
			status = model.AppSSHEndpointStatusUnsupported
			statusReason = "external-owned runtimes do not support native ssh routes yet"
		}
	} else {
		status = model.AppSSHEndpointStatusUnavailable
		statusReason = "runtime is missing"
	}

	ssh := &model.AppSSHSpec{
		Enabled:            true,
		TargetPort:         update.TargetPort,
		User:               update.User,
		AuthorizedKeyIDs:   append([]string(nil), update.AuthorizedKeyIDs...),
		AuthorizedKeys:     authorizedKeys,
		AllowTCPForwarding: update.AllowTCPForwarding,
	}
	app.Spec.SSH = model.NormalizeAppSSHSpec(ssh)
	app.UpdatedAt = time.Now().UTC()
	if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
		return model.App{}, model.AppSSHEndpoint{}, err
	}

	endpoint, exists, err := s.pgGetAppSSHEndpointForUpdateTx(ctx, tx, appID)
	if err != nil {
		return model.App{}, model.AppSSHEndpoint{}, err
	}
	if !exists {
		port, err := s.pgAllocateAppSSHPublicPortTx(ctx, tx, update.PublicPortStart, update.PublicPortEnd, 0)
		if err != nil {
			return model.App{}, model.AppSSHEndpoint{}, err
		}
		now := time.Now().UTC()
		endpoint = model.AppSSHEndpoint{
			ID:         model.NewID("sshend"),
			TenantID:   app.TenantID,
			ProjectID:  app.ProjectID,
			AppID:      app.ID,
			PublicPort: port,
			CreatedAt:  now,
		}
	}
	endpoint.TenantID = app.TenantID
	endpoint.ProjectID = app.ProjectID
	endpoint.RuntimeID = app.Spec.RuntimeID
	endpoint.RuntimeType = runtimeType
	endpoint.EdgeGroupID = edgeGroupID
	endpoint.Hostname = strings.TrimSpace(update.Hostname)
	endpoint.TargetNamespace = runtimepkg.NamespaceForTenant(app.TenantID)
	endpoint.TargetService = runtimepkg.RuntimeAppServiceName(app)
	endpoint.TargetHost = endpoint.TargetService + "." + endpoint.TargetNamespace + ".svc.cluster.local"
	endpoint.TargetPort = app.Spec.SSH.TargetPort
	endpoint.User = app.Spec.SSH.User
	endpoint.Status = status
	endpoint.StatusReason = statusReason
	endpoint.ReleasedAt = nil
	endpoint.UpdatedAt = time.Now().UTC()
	if err := s.pgUpsertAppSSHEndpointTx(ctx, tx, endpoint); err != nil {
		return model.App{}, model.AppSSHEndpoint{}, err
	}

	if err := tx.Commit(); err != nil {
		return model.App{}, model.AppSSHEndpoint{}, fmt.Errorf("commit upsert app ssh transaction: %w", err)
	}
	normalizeAppStatusForRead(&app)
	if err := s.pgHydrateAppBackingServices(ctx, &app); err != nil {
		return model.App{}, model.AppSSHEndpoint{}, err
	}
	return app, normalizeAppSSHEndpointForRead(endpoint), nil
}

func (s *Store) DisableAppSSH(appID string) (model.App, model.AppSSHEndpoint, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return model.App{}, model.AppSSHEndpoint{}, ErrInvalidInput
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.App{}, model.AppSSHEndpoint{}, fmt.Errorf("begin disable app ssh transaction: %w", err)
	}
	defer tx.Rollback()

	app, err := s.pgGetAppTx(ctx, tx, appID, true)
	if err != nil {
		return model.App{}, model.AppSSHEndpoint{}, mapDBErr(err)
	}
	if isDeletedApp(app) {
		return model.App{}, model.AppSSHEndpoint{}, ErrNotFound
	}
	app.Spec.SSH = nil
	app.UpdatedAt = time.Now().UTC()
	if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
		return model.App{}, model.AppSSHEndpoint{}, err
	}

	endpoint, exists, err := s.pgGetAppSSHEndpointForUpdateTx(ctx, tx, appID)
	if err != nil {
		return model.App{}, model.AppSSHEndpoint{}, err
	}
	if exists {
		now := time.Now().UTC()
		endpoint.Status = model.AppSSHEndpointStatusDisabled
		endpoint.StatusReason = "ssh disabled"
		endpoint.ReleasedAt = &now
		endpoint.UpdatedAt = now
		if err := s.pgUpsertAppSSHEndpointTx(ctx, tx, endpoint); err != nil {
			return model.App{}, model.AppSSHEndpoint{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return model.App{}, model.AppSSHEndpoint{}, fmt.Errorf("commit disable app ssh transaction: %w", err)
	}
	normalizeAppStatusForRead(&app)
	if err := s.pgHydrateAppBackingServices(ctx, &app); err != nil {
		return model.App{}, model.AppSSHEndpoint{}, err
	}
	return app, normalizeAppSSHEndpointForRead(endpoint), nil
}

func (s *Store) RotateAppSSHPort(appID string, start, end int) (model.AppSSHEndpoint, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return model.AppSSHEndpoint{}, ErrInvalidInput
	}
	start, end = normalizeAppSSHPortRange(start, end)
	return withTxValue(s, 15*time.Second, func(ctx context.Context, tx *sql.Tx) (model.AppSSHEndpoint, error) {

		endpoint, exists, err := s.pgGetAppSSHEndpointForUpdateTx(ctx, tx, appID)
		if err != nil {
			return model.AppSSHEndpoint{}, err
		}
		if !exists {
			return model.AppSSHEndpoint{}, ErrNotFound
		}
		port, err := s.pgAllocateAppSSHPublicPortTx(ctx, tx, start, end, endpoint.PublicPort)
		if err != nil {
			return model.AppSSHEndpoint{}, err
		}
		endpoint.PublicPort = port
		endpoint.UpdatedAt = time.Now().UTC()
		if err := s.pgUpsertAppSSHEndpointTx(ctx, tx, endpoint); err != nil {
			return model.AppSSHEndpoint{}, err
		}
		return normalizeAppSSHEndpointForRead(endpoint), nil
	})
}

func (s *Store) ListEdgeSSHRoutes(options AppSSHRouteOptions) ([]model.EdgeSSHRoute, error) {
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) ([]model.EdgeSSHRoute, error) {

		rows, err := s.db.QueryContext(ctx, appSSHEndpointSelectColumns+`
WHERE status IN ('pending', 'ready')
ORDER BY public_port ASC
`)
		if err != nil {
			return nil, fmt.Errorf("list edge ssh routes: %w", err)
		}
		defer rows.Close()

		routes := make([]model.EdgeSSHRoute, 0)
		for rows.Next() {
			endpoint, err := scanAppSSHEndpoint(rows)
			if err != nil {
				return nil, err
			}
			route, ok := edgeSSHRouteFromEndpoint(endpoint, options)
			if ok {
				routes = append(routes, route)
			}
		}
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("iterate edge ssh routes: %w", err)
		}
		sort.Slice(routes, func(i, j int) bool {
			return routes[i].PublicPort < routes[j].PublicPort
		})
		return routes, nil
	})
}

func normalizeAppSSHUpdate(update AppSSHUpdate) AppSSHUpdate {
	update.TargetPort = normalizePort(update.TargetPort, model.DefaultAppSSHPort)
	update.User = strings.TrimSpace(update.User)
	if update.User == "" {
		update.User = model.DefaultAppSSHUser
	}
	update.AuthorizedKeyIDs = uniqueTrimmedStrings(update.AuthorizedKeyIDs)
	update.AuthorizedKeys = model.NormalizeSSHPublicKeys(update.AuthorizedKeys)
	update.PublicPortStart, update.PublicPortEnd = normalizeAppSSHPortRange(update.PublicPortStart, update.PublicPortEnd)
	return update
}

func normalizeAppSSHPortRange(start, end int) (int, int) {
	if start <= 0 {
		start = model.DefaultAppSSHPublicPortStart
	}
	if end <= 0 {
		end = model.DefaultAppSSHPublicPortEnd
	}
	if end < start {
		start, end = end, start
	}
	if start < 1 {
		start = 1
	}
	if end > 65535 {
		end = 65535
	}
	return start, end
}

func normalizePort(port int, fallback int) int {
	if port <= 0 || port > 65535 {
		return fallback
	}
	return port
}

func edgeSSHRouteFromEndpoint(endpoint model.AppSSHEndpoint, options AppSSHRouteOptions) (model.EdgeSSHRoute, bool) {
	endpoint = normalizeAppSSHEndpointForRead(endpoint)
	if endpoint.Status != model.AppSSHEndpointStatusPending && endpoint.Status != model.AppSSHEndpointStatusReady {
		return model.EdgeSSHRoute{}, false
	}
	if endpoint.PublicPort <= 0 || endpoint.TargetPort <= 0 || strings.TrimSpace(endpoint.TargetHost) == "" {
		return model.EdgeSSHRoute{}, false
	}
	if edgeGroupID := strings.TrimSpace(options.EdgeGroupID); edgeGroupID != "" && strings.TrimSpace(endpoint.EdgeGroupID) != "" && endpoint.EdgeGroupID != edgeGroupID {
		return model.EdgeSSHRoute{}, false
	}
	status := model.AppSSHEndpointStatusReady
	statusReason := endpoint.StatusReason
	if endpoint.Status == model.AppSSHEndpointStatusPending {
		status = model.AppSSHEndpointStatusPending
		if statusReason == "" {
			statusReason = "app ssh endpoint is not confirmed ready yet"
		}
	}
	route := model.EdgeSSHRoute{
		AppID:           endpoint.AppID,
		TenantID:        endpoint.TenantID,
		RuntimeID:       endpoint.RuntimeID,
		RuntimeType:     endpoint.RuntimeType,
		EdgeGroupID:     endpoint.EdgeGroupID,
		Hostname:        endpoint.Hostname,
		PublicPort:      endpoint.PublicPort,
		TargetHost:      endpoint.TargetHost,
		TargetPort:      endpoint.TargetPort,
		User:            endpoint.User,
		Status:          status,
		StatusReason:    statusReason,
		RouteGeneration: fmt.Sprintf("%s:%d:%s:%d", endpoint.AppID, endpoint.PublicPort, endpoint.TargetHost, endpoint.TargetPort),
	}
	return route, true
}

func normalizeAppSSHEndpointForRead(endpoint model.AppSSHEndpoint) model.AppSSHEndpoint {
	endpoint.Status = model.NormalizeAppSSHEndpointStatus(endpoint.Status)
	if endpoint.Status == "" {
		endpoint.Status = model.AppSSHEndpointStatusPending
	}
	if endpoint.User == "" {
		endpoint.User = model.DefaultAppSSHUser
	}
	if endpoint.TargetPort <= 0 {
		endpoint.TargetPort = model.DefaultAppSSHPort
	}
	return endpoint
}

func removeStringValue(values []string, removed string) []string {
	out := values[:0]
	for _, value := range values {
		if value == removed {
			continue
		}
		out = append(out, value)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func uniqueTrimmedStrings(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	seen := map[string]struct{}{}
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func sshPublicKeyComment(publicKey string) string {
	fields := strings.Fields(publicKey)
	if len(fields) < 3 {
		return ""
	}
	return strings.Join(fields[2:], " ")
}

func edgeGroupIDForRuntime(runtimeObj model.Runtime) string {
	if edgeGroupID := firstRuntimeLabelValue(runtimeObj.Labels, runtimepkg.EdgeGroupIDLabelKey, "edge_group_id", "edgeGroupID"); edgetopology.ValidAuthorityID(edgeGroupID) {
		return edgeGroupID
	}
	return ""
}

func firstRuntimeLabelValue(labels map[string]string, keys ...string) string {
	for _, key := range keys {
		if value := strings.TrimSpace(labels[key]); value != "" {
			return value
		}
	}
	return ""
}

const sshKeySelectColumns = `
SELECT id, tenant_id, label, public_key, fingerprint, status, comment, created_at, updated_at, last_used_at
FROM fugue_ssh_keys
`

const appSSHEndpointSelectColumns = `
SELECT id, tenant_id, project_id, app_id, runtime_id, runtime_type, edge_group_id, hostname, public_port,
	target_namespace, target_service, target_host, target_port, ssh_user, status, status_reason,
	host_key_fingerprint, created_at, updated_at, released_at
FROM fugue_app_ssh_endpoints
`

func (s *Store) pgCreateSSHKey(tenantID, label, publicKey, fingerprint string) (model.SSHKey, error) {
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.SSHKey, error) {

		now := time.Now().UTC()
		key, err := scanSSHKey(s.db.QueryRowContext(ctx, `
INSERT INTO fugue_ssh_keys (id, tenant_id, label, public_key, fingerprint, status, comment, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
RETURNING id, tenant_id, label, public_key, fingerprint, status, comment, created_at, updated_at, last_used_at
`, model.NewID("sshkey"), tenantID, label, publicKey, fingerprint, model.SSHKeyStatusActive, sshPublicKeyComment(publicKey), now, now))
		if err != nil {
			return model.SSHKey{}, mapDBErr(err)
		}
		return key, nil
	})
}

func (s *Store) pgValidateSSHKeysTx(ctx context.Context, tx *sql.Tx, tenantID string, keyIDs []string) error {
	for _, id := range keyIDs {
		var exists bool
		if err := tx.QueryRowContext(ctx, `
SELECT EXISTS (
	SELECT 1
	FROM fugue_ssh_keys
	WHERE id = $1
	  AND tenant_id = $2
	  AND status = $3
)
`, id, tenantID, model.SSHKeyStatusActive).Scan(&exists); err != nil {
			return fmt.Errorf("validate ssh key %s: %w", id, err)
		}
		if !exists {
			return ErrNotFound
		}
	}
	return nil
}

func (s *Store) pgResolveAppSSHAuthorizedKeysTx(ctx context.Context, tx *sql.Tx, tenantID string, keyIDs, inlineKeys []string) ([]string, error) {
	keys := make([]string, 0, len(keyIDs)+len(inlineKeys))
	for _, id := range keyIDs {
		var publicKey string
		if err := tx.QueryRowContext(ctx, `
SELECT public_key
FROM fugue_ssh_keys
WHERE id = $1
  AND tenant_id = $2
  AND status = $3
`, id, tenantID, model.SSHKeyStatusActive).Scan(&publicKey); err != nil {
			return nil, mapDBErr(err)
		}
		keys = append(keys, publicKey)
	}
	keys = append(keys, inlineKeys...)
	return model.NormalizeSSHPublicKeys(keys), nil
}

func (s *Store) pgRuntimeByIDTx(ctx context.Context, tx *sql.Tx, runtimeID string) (model.Runtime, bool, error) {
	runtimeID = strings.TrimSpace(runtimeID)
	if runtimeID == "" {
		return model.Runtime{}, false, nil
	}
	runtimeObj, err := s.pgGetRuntimeTx(ctx, tx, runtimeID, false)
	if err != nil {
		if err == sql.ErrNoRows || err == ErrNotFound {
			return model.Runtime{}, false, nil
		}
		return model.Runtime{}, false, mapDBErr(err)
	}
	return runtimeObj, true, nil
}

func (s *Store) pgGetAppSSHEndpointForUpdateTx(ctx context.Context, tx *sql.Tx, appID string) (model.AppSSHEndpoint, bool, error) {
	endpoint, err := scanAppSSHEndpoint(tx.QueryRowContext(ctx, appSSHEndpointSelectColumns+` WHERE app_id = $1 FOR UPDATE`, appID))
	if err != nil {
		if err == sql.ErrNoRows {
			return model.AppSSHEndpoint{}, false, nil
		}
		return model.AppSSHEndpoint{}, false, mapDBErr(err)
	}
	return normalizeAppSSHEndpointForRead(endpoint), true, nil
}

func (s *Store) pgAllocateAppSSHPublicPortTx(ctx context.Context, tx *sql.Tx, start, end, exclude int) (int, error) {
	start, end = normalizeAppSSHPortRange(start, end)
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('fugue.ssh-public-ports/v1',0))`); err != nil {
		return 0, err
	}
	rows, err := tx.QueryContext(ctx, `
SELECT public_port, status, released_at
FROM fugue_app_ssh_endpoints
WHERE public_port BETWEEN $1 AND $2
`, start, end)
	if err != nil {
		return 0, fmt.Errorf("list allocated app ssh ports: %w", err)
	}
	defer rows.Close()

	used := map[int]struct{}{}
	now := time.Now().UTC()
	for rows.Next() {
		var (
			port       int
			status     string
			releasedAt sql.NullTime
		)
		if err := rows.Scan(&port, &status, &releasedAt); err != nil {
			return 0, err
		}
		if port == exclude {
			continue
		}
		if model.NormalizeAppSSHEndpointStatus(status) == model.AppSSHEndpointStatusReleased ||
			model.NormalizeAppSSHEndpointStatus(status) == model.AppSSHEndpointStatusDisabled {
			if releasedAt.Valid && now.Sub(releasedAt.Time) > time.Hour {
				continue
			}
		}
		used[port] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("iterate allocated app ssh ports: %w", err)
	}
	var managedBindingsExist bool
	if err := tx.QueryRowContext(ctx, `SELECT to_regclass('fugue_managed_ssh_bindings') IS NOT NULL`).Scan(&managedBindingsExist); err != nil {
		return 0, err
	}
	if managedBindingsExist {
		reserved, err := tx.QueryContext(ctx, `SELECT public_port FROM fugue_managed_ssh_bindings WHERE public_port BETWEEN $1 AND $2`, start, end)
		if err != nil {
			return 0, err
		}
		for reserved.Next() {
			var port int
			if err := reserved.Scan(&port); err != nil {
				reserved.Close()
				return 0, err
			}
			used[port] = struct{}{}
		}
		reserved.Close()
		if err := reserved.Err(); err != nil {
			return 0, err
		}
	}
	for port := start; port <= end; port++ {
		if port == exclude {
			continue
		}
		if _, ok := used[port]; !ok {
			return port, nil
		}
	}
	return 0, ErrConflict
}

func (s *Store) pgUpsertAppSSHEndpointTx(ctx context.Context, tx *sql.Tx, endpoint model.AppSSHEndpoint) error {
	endpoint = normalizeAppSSHEndpointForRead(endpoint)
	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_app_ssh_endpoints (
	id, tenant_id, project_id, app_id, runtime_id, runtime_type, edge_group_id, hostname, public_port,
	target_namespace, target_service, target_host, target_port, ssh_user, status, status_reason,
	host_key_fingerprint, created_at, updated_at, released_at
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20)
ON CONFLICT (app_id) DO UPDATE SET
	tenant_id = EXCLUDED.tenant_id,
	project_id = EXCLUDED.project_id,
	runtime_id = EXCLUDED.runtime_id,
	runtime_type = EXCLUDED.runtime_type,
	edge_group_id = EXCLUDED.edge_group_id,
	hostname = EXCLUDED.hostname,
	public_port = EXCLUDED.public_port,
	target_namespace = EXCLUDED.target_namespace,
	target_service = EXCLUDED.target_service,
	target_host = EXCLUDED.target_host,
	target_port = EXCLUDED.target_port,
	ssh_user = EXCLUDED.ssh_user,
	status = EXCLUDED.status,
	status_reason = EXCLUDED.status_reason,
	host_key_fingerprint = EXCLUDED.host_key_fingerprint,
	updated_at = EXCLUDED.updated_at,
	released_at = EXCLUDED.released_at
`, endpoint.ID, endpoint.TenantID, endpoint.ProjectID, endpoint.AppID, endpoint.RuntimeID, endpoint.RuntimeType,
		endpoint.EdgeGroupID, endpoint.Hostname, endpoint.PublicPort, endpoint.TargetNamespace, endpoint.TargetService,
		endpoint.TargetHost, endpoint.TargetPort, endpoint.User, endpoint.Status, endpoint.StatusReason,
		endpoint.HostKeyFingerprint, endpoint.CreatedAt, endpoint.UpdatedAt, endpoint.ReleasedAt); err != nil {
		return mapDBErr(fmt.Errorf("upsert app ssh endpoint %s: %w", endpoint.AppID, err))
	}
	return nil
}

func scanSSHKey(scanner sqlScanner) (model.SSHKey, error) {
	var key model.SSHKey
	var lastUsedAt sql.NullTime
	if err := scanner.Scan(
		&key.ID,
		&key.TenantID,
		&key.Label,
		&key.PublicKey,
		&key.Fingerprint,
		&key.Status,
		&key.Comment,
		&key.CreatedAt,
		&key.UpdatedAt,
		&lastUsedAt,
	); err != nil {
		return model.SSHKey{}, err
	}
	if key.Status == "" {
		key.Status = model.SSHKeyStatusActive
	}
	if lastUsedAt.Valid {
		key.LastUsedAt = &lastUsedAt.Time
	}
	return key, nil
}

func scanAppSSHEndpoint(scanner sqlScanner) (model.AppSSHEndpoint, error) {
	var endpoint model.AppSSHEndpoint
	var releasedAt sql.NullTime
	if err := scanner.Scan(
		&endpoint.ID,
		&endpoint.TenantID,
		&endpoint.ProjectID,
		&endpoint.AppID,
		&endpoint.RuntimeID,
		&endpoint.RuntimeType,
		&endpoint.EdgeGroupID,
		&endpoint.Hostname,
		&endpoint.PublicPort,
		&endpoint.TargetNamespace,
		&endpoint.TargetService,
		&endpoint.TargetHost,
		&endpoint.TargetPort,
		&endpoint.User,
		&endpoint.Status,
		&endpoint.StatusReason,
		&endpoint.HostKeyFingerprint,
		&endpoint.CreatedAt,
		&endpoint.UpdatedAt,
		&releasedAt,
	); err != nil {
		return model.AppSSHEndpoint{}, err
	}
	if releasedAt.Valid {
		endpoint.ReleasedAt = &releasedAt.Time
	}
	return normalizeAppSSHEndpointForRead(endpoint), nil
}
