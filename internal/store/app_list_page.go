package store

import (
	"context"
	"fmt"
	"fugue/internal/model"
	"slices"
	"strings"
	"time"
)

type AppListSort string

const (
	AppListSortCreatedAtDesc AppListSort = "created_at_desc"
	AppListSortCreatedAtAsc  AppListSort = "created_at_asc"
	AppListSortUpdatedAtDesc AppListSort = "updated_at_desc"
	AppListSortNameAsc       AppListSort = "name_asc"
)

type AppListPageDirection string

const (
	AppListPageDirectionNext     AppListPageDirection = "next"
	AppListPageDirectionPrevious AppListPageDirection = "previous"
)

type AppListPageCursor struct {
	Direction AppListPageDirection
	ID        string
	Name      string
	Timestamp time.Time
}

type AppListPageOptions struct {
	Summary            bool
	Cursor             *AppListPageCursor
	Domain             string
	Limit              int
	Phase              string
	PlatformAdmin      bool
	PrincipalProjectID string
	WorkloadAppID      string
	WorkloadChildren   bool
	ProjectID          string
	Query              string
	Sort               AppListSort
	SourceRef          string
	TenantID           string
}

type AppListPage struct {
	Timing          AppListReadTiming
	Apps            []model.App
	HasNextPage     bool
	HasPreviousPage bool
	TotalItems      int64
}

// ListAppsPage uses one visibility and filter predicate for every response.
// A zero limit preserves the original unpaged list without a count query.
func (s *Store) ListAppsPage(options AppListPageOptions) (AppListPage, error) {
	if options.Limit < 0 || (options.Limit == 0 && options.Cursor != nil) {
		return AppListPage{}, ErrInvalidInput
	}
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (AppListPage, error) {
		var page AppListPage
		where, args := buildAppListPageWhere(options)
		paged := options.Limit > 0
		if paged {
			if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM fugue_apps a "+where, args...).Scan(&page.TotalItems); err != nil {
				return page, fmt.Errorf("count app page: %w", err)
			}
		}
		query := appListSelect(options.Summary) + where
		if options.Cursor != nil {
			predicate, values := appListCursorPredicate(options.Sort, *options.Cursor, len(args)+1)
			query += " AND " + predicate
			args = append(args, values...)
		}
		reverse := options.Cursor != nil && options.Cursor.Direction == AppListPageDirectionPrevious
		query += " ORDER BY " + appListPageOrderSQL(options.Sort, reverse)
		if paged {
			args = append(args, options.Limit+1)
			query += fmt.Sprintf(" LIMIT $%d", len(args))
		}
		var timing *AppListReadTiming
		if options.Summary {
			timing = &page.Timing
		}
		apps, err := s.pgReadAppRows(ctx, query, args, false, timing)
		if err != nil {
			return page, err
		}
		overflow := paged && len(apps) > options.Limit
		if overflow {
			apps = apps[:options.Limit]
		}
		if reverse {
			slices.Reverse(apps)
			page.HasPreviousPage, page.HasNextPage = overflow, true
		} else {
			page.HasPreviousPage, page.HasNextPage = options.Cursor != nil, overflow
		}
		if len(apps) > 0 && options.WorkloadAppID == "" {
			started := time.Now()
			if err := s.pgHydrateAppsBackingServices(ctx, apps); err != nil {
				return page, err
			}
			page.Timing.Services = time.Since(started)
		}
		page.Apps = apps
		return page, nil
	})
}

func appListSelect(summary bool) string {
	spec := "a.spec_json"
	if summary {
		spec = `CASE WHEN jsonb_typeof(a.spec_json)='object' THEN a.spec_json - ARRAY['env','generated_env','files','command','args','compose_runtime'] ELSE a.spec_json END`
	}
	return `SELECT a.id, a.tenant_id, a.project_id, a.name, a.description, a.source_json, a.route_json, ` + spec + `, a.status_json, a.created_at, a.updated_at FROM fugue_apps a `
}

// Only values of public fields are searchable. Unnest each field separately so
// a match cannot cross field boundaries. Old flat source records remain readable.
func appSourceMatch(needle string) string {
	return `EXISTS (
 SELECT 1 FROM (VALUES (a.source_json), (a.source_json->'origin_source'), (a.source_json->'build_source')) AS sources(doc)
 CROSS JOIN unnest(ARRAY['type','repo_url','repo_branch','image_ref','resolved_image_ref','upload_id','upload_filename','archive_sha256','source_dir','build_strategy','commit_sha','dockerfile_path','build_context_dir','image_name_suffix','compose_service','detected_provider','detected_stack']) AS fields(name)
 WHERE strpos(lower(doc->>fields.name),lower(` + needle + `))>0)`
}

func appDomainMatch(needle string) string {
	return `(
 strpos(lower(a.route_json->>'hostname'),lower(` + needle + `))>0
 OR strpos(lower(a.route_json->>'public_url'),lower(` + needle + `))>0
 OR strpos(lower(a.route_json->>'base_domain'),lower(` + needle + `))>0
 OR EXISTS (SELECT 1 FROM fugue_app_domains d WHERE d.app_id=a.id AND d.tenant_id=a.tenant_id
    AND d.status='verified' AND strpos(lower(d.hostname),lower(` + needle + `))>0))`
}

func buildAppListPageWhere(options AppListPageOptions) (string, []any) {
	clauses := []string{
		`lower(trim(COALESCE(a.status_json->>'phase', ''))) NOT IN ('deleted', 'deleting')`,
		`NOT (
  (lower(a.name) LIKE '%-deleted' OR lower(a.name) LIKE '%-deleted-%')
  AND CASE WHEN COALESCE(a.spec_json->>'replicas', '') ~ '^[0-9]+$' THEN (a.spec_json->>'replicas')::integer ELSE 0 END <= 0
  AND CASE WHEN COALESCE(a.status_json->>'current_replicas', '') ~ '^[0-9]+$' THEN (a.status_json->>'current_replicas')::integer ELSE 0 END <= 0
  AND trim(COALESCE(a.status_json->>'current_runtime_id', '')) = ''
)`,
	}
	args := make([]any, 0, 8)
	addArg := func(value any) string {
		args = append(args, value)
		return fmt.Sprintf("$%d", len(args))
	}

	tenantID := strings.TrimSpace(options.TenantID)
	if tenantID != "" || !options.PlatformAdmin {
		clauses = append(clauses, "a.tenant_id = "+addArg(tenantID))
	}
	if principalProjectID := strings.TrimSpace(options.PrincipalProjectID); principalProjectID != "" && !options.PlatformAdmin {
		clauses = append(clauses, "a.project_id = "+addArg(principalProjectID))
	}
	if id := strings.TrimSpace(options.WorkloadAppID); id != "" {
		bound := addArg(id)
		predicate := "a.id = " + bound
		if options.WorkloadChildren {
			predicate += " OR EXISTS (SELECT 1 FROM fugue_workload_children c WHERE c.child_app_id=a.id AND c.parent_app_id=" + bound + ")"
		}
		clauses = append(clauses, "("+predicate+")")
	}
	if projectID := strings.TrimSpace(options.ProjectID); projectID != "" {
		clauses = append(clauses, "a.project_id = "+addArg(projectID))
	}
	if phase := strings.TrimSpace(options.Phase); phase != "" {
		clauses = append(clauses, "lower(trim(COALESCE(a.status_json->>'phase', ''))) = "+addArg(strings.ToLower(phase)))
	}
	if sourceRef := strings.TrimSpace(options.SourceRef); sourceRef != "" {
		clauses = append(clauses, appSourceMatch(addArg(sourceRef)))
	}
	if domain := strings.TrimSpace(options.Domain); domain != "" {
		clauses = append(clauses, appDomainMatch(addArg(domain)))
	}
	if q := strings.TrimSpace(options.Query); q != "" {
		needle := addArg(q)
		clauses = append(clauses, `(EXISTS (SELECT 1 FROM unnest(ARRAY[a.id,a.name,a.description,a.project_id,a.tenant_id,a.route_json->>'domain_name',a.route_json->>'entrypoint_name']) AS field(value)
  WHERE strpos(lower(field.value),lower(`+needle+`))>0) OR `+appDomainMatch(needle)+` OR `+appSourceMatch(needle)+`)`)
	}
	return "WHERE " + strings.Join(clauses, " AND "), args
}

func appListCursorPredicate(sortOrder AppListSort, cursor AppListPageCursor, firstArg int) (string, []any) {
	direction := cursor.Direction
	switch sortOrder {
	case AppListSortCreatedAtAsc:
		operator := ">"
		if direction == AppListPageDirectionPrevious {
			operator = "<"
		}
		return fmt.Sprintf("(a.created_at, a.id) %s ($%d, $%d)", operator, firstArg, firstArg+1), []any{cursor.Timestamp, cursor.ID}
	case AppListSortUpdatedAtDesc:
		operator := "<"
		if direction == AppListPageDirectionPrevious {
			operator = ">"
		}
		return fmt.Sprintf("(a.updated_at, a.id) %s ($%d, $%d)", operator, firstArg, firstArg+1), []any{cursor.Timestamp, cursor.ID}
	case AppListSortNameAsc:
		operator := ">"
		if direction == AppListPageDirectionPrevious {
			operator = "<"
		}
		return fmt.Sprintf("(lower(a.name), a.id) %s ($%d, $%d)", operator, firstArg, firstArg+1), []any{strings.ToLower(cursor.Name), cursor.ID}
	default:
		operator := "<"
		if direction == AppListPageDirectionPrevious {
			operator = ">"
		}
		return fmt.Sprintf("(a.created_at, a.id) %s ($%d, $%d)", operator, firstArg, firstArg+1), []any{cursor.Timestamp, cursor.ID}
	}
}

func appListPageOrderSQL(sortOrder AppListSort, reverse bool) string {
	switch sortOrder {
	case AppListSortCreatedAtAsc:
		if reverse {
			return "a.created_at DESC, a.id DESC"
		}
		return "a.created_at ASC, a.id ASC"
	case AppListSortUpdatedAtDesc:
		if reverse {
			return "a.updated_at ASC, a.id ASC"
		}
		return "a.updated_at DESC, a.id DESC"
	case AppListSortNameAsc:
		if reverse {
			return "lower(a.name) DESC, a.id DESC"
		}
		return "lower(a.name) ASC, a.id ASC"
	default:
		if reverse {
			return "a.created_at ASC, a.id ASC"
		}
		return "a.created_at DESC, a.id DESC"
	}
}
