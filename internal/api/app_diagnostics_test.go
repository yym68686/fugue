package api

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/jackc/pgx/v5/pgconn"

	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
)

func TestDatabaseDiagnosticsAcceptPoolDSNWithoutForwardingPoolParameters(t *testing.T) {
	dsn := os.Getenv("FUGUE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("FUGUE_TEST_DATABASE_URL is not configured")
	}
	u, err := url.Parse(dsn)
	mustNoErr(t, err)
	q := u.Query()
	q.Set("pool_max_conns", "20")
	q.Set("pool_min_conns", "2")
	q.Set("pool_max_conn_lifetime", "1h")
	q.Set("application_name", "diagnostic-pool-parser")
	u.RawQuery = q.Encode()
	db, err := openAppDiagnosticDatabase("pgx", u.String())
	mustNoErr(t, err)
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result, err := queryAppDatabase(ctx, db, appDatabaseConnection{}, `select current_setting('application_name') as application_name,current_setting('transaction_read_only') as read_only`, 10)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(result.Rows) != 1 || result.Rows[0]["application_name"] != "diagnostic-pool-parser" || result.Rows[0]["read_only"] != "on"), "server parameters or read-only safety changed: %+v", result)
	// Exercise NewServer's default opener as well: a helper-only test would
	// miss initialization still wiring the old sql.Open path in production.
	_, server, apiKey, app := setupAppConfigTestServer(t, model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared", Env: map[string]string{"DATABASE_URL": u.String()}})
	recorder := mustJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/database/query", apiKey, map[string]any{"sql": `select current_setting('transaction_read_only') as read_only`}, http.StatusOK)
	var response appDatabaseQueryResponse
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, !(!response.ReadOnly || len(response.Rows) != 1 || response.Rows[0]["read_only"] != "on"), "HTTP diagnostics did not preserve read-only transaction: %+v", response)
}

type diagnosticRoundTripFunc func(*http.Request) (*http.Response, error)

func (fn diagnosticRoundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func TestQueryAppDatabaseRequiresBindingBeforeOpen(t *testing.T) {
	_, server, key, app := setupAppConfigTestServer(t, model.AppSpec{
		Image: "ghcr.io/example/demo:latest", Replicas: 1, RuntimeID: "runtime_managed_shared",
		Env: map[string]string{"DATABASE_URL": "postgresql://unused.invalid/demo"},
	})
	server.openAppDatabase = func(string, string) (*sql.DB, error) {
		t.Fatal("database opened without a managed binding")
		return nil, nil
	}
	mustJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/database/query", key, map[string]any{"sql": "select 1"}, http.StatusForbidden)
}

func TestQueryAppDatabaseUsesEffectiveConnection(t *testing.T) {
	t.Parallel()

	_, server, apiKey, app := setupAppConfigTestServer(t, model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Postgres:  &model.AppPostgresSpec{ServiceName: "demo-db", Database: "demo", User: "demo", Password: "secret"},
		Env:       map[string]string{"DATABASE_URL": "postgresql://demo:secret@db.internal:5432/demo"},
	})

	db, mock, err := sqlmock.New()
	mustNoErr(t, err)
	defer db.Close()

	server.openAppDatabase = func(driverName, dsn string) (*sql.DB, error) {
		testkit.Requiref(t, driverName == "pgx", "expected pgx driver, got %q", driverName)
		testkit.Requiref(t, dsn == "postgresql://demo:secret@demo-db."+runtime.NamespaceForTenant(app.TenantID)+".svc.cluster.local:5432/demo", "unexpected dsn %q", dsn)
		return db, nil
	}

	rows := sqlmock.NewRows([]string{"id", "status"}).
		AddRow(1, "ok").
		AddRow(2, "error")
	mock.ExpectBegin()
	mock.ExpectQuery("select id, status from gateway_request_logs order by id").
		WillReturnRows(rows)
	mock.ExpectCommit()

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/database/query", apiKey, map[string]any{
		"sql":      "select id, status from gateway_request_logs order by id",
		"max_rows": 10,
	})
	mustStatus(t, recorder, http.StatusOK)

	var response struct {
		Database string                   `json:"database"`
		Host     string                   `json:"host"`
		User     string                   `json:"user"`
		Columns  []appDatabaseQueryColumn `json:"columns"`
		Rows     []map[string]any         `json:"rows"`
		ReadOnly bool                     `json:"read_only"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, !(response.Database != "demo" || response.Host != "demo-db."+runtime.NamespaceForTenant(app.TenantID)+".svc.cluster.local" || response.User != "demo"), "unexpected query target %+v", response)
	testkit.Requiref(t, response.ReadOnly, "expected read_only=true, got %+v", response)
	testkit.Requiref(t, !(len(response.Columns) != 2 || response.Columns[0].Name != "id" || response.Columns[1].Name != "status"), "unexpected columns %+v", response.Columns)
	testkit.Requiref(t, len(response.Rows) == 2, "expected 2 rows, got %+v", response.Rows)
	if got := response.Rows[0]["status"]; got != "ok" {
		t.Fatalf("expected first row status ok, got %#v", got)
	}
	mustNoErr(t, mock.ExpectationsWereMet())
}

func TestQueryAppDatabaseMapsExecutionErrors(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		want     int
		wantCode string
	}{
		{name: "invalid SQL reference", err: &pgconn.PgError{Code: "42703", Message: "column does not exist"}, want: http.StatusBadRequest, wantCode: "invalid_request"},
		{name: "SQL syntax error", err: &pgconn.PgError{Code: "42601", Message: "syntax error"}, want: http.StatusBadRequest, wantCode: "invalid_request"},
		{name: "undefined relation", err: &pgconn.PgError{Code: "42P01", Message: "relation does not exist"}, want: http.StatusBadRequest, wantCode: "invalid_request"},
		{name: "invalid data expression", err: &pgconn.PgError{Code: "22012", Message: "division by zero"}, want: http.StatusBadRequest, wantCode: "invalid_request"},
		{name: "unsupported SQL feature", err: &pgconn.PgError{Code: "0A000", Message: "feature not supported"}, want: http.StatusBadRequest, wantCode: "invalid_request"},
		{name: "database privilege failure", err: &pgconn.PgError{Code: "42501", Message: "insufficient privilege"}, want: http.StatusServiceUnavailable, wantCode: "temporarily_unavailable"},
		{name: "integrity constraint", err: &pgconn.PgError{Code: "23505", Message: "unique constraint violation"}, want: http.StatusServiceUnavailable, wantCode: "temporarily_unavailable"},
		{name: "PostgreSQL query canceled", err: &pgconn.PgError{Code: "57014", Message: "canceling statement due to user request"}, want: http.StatusGatewayTimeout, wantCode: "temporarily_unavailable"},
		{name: "context deadline", err: context.DeadlineExceeded, want: http.StatusGatewayTimeout, wantCode: "temporarily_unavailable"},
		{name: "database unavailable", err: errors.New("connection reset"), want: http.StatusServiceUnavailable, wantCode: "temporarily_unavailable"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, server, apiKey, app := setupAppConfigTestServer(t, model.AppSpec{
				Image:     "ghcr.io/example/demo:latest",
				Ports:     []int{8080},
				Replicas:  1,
				RuntimeID: "runtime_managed_shared",
				Postgres:  &model.AppPostgresSpec{ServiceName: "demo-db", Database: "demo", User: "demo", Password: "secret"},
			})
			db, mock, err := sqlmock.New()
			mustNoErr(t, err)
			defer db.Close()
			server.openAppDatabase = func(string, string) (*sql.DB, error) { return db, nil }
			mock.ExpectBegin()
			mock.ExpectQuery("select missing_column").WillReturnError(tc.err)
			mock.ExpectRollback()

			recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/database/query", apiKey, map[string]any{
				"sql": "select missing_column from diagnostic_table",
			})
			testkit.Requiref(t, recorder.Code == tc.want, "unexpected status: got=%d want=%d body=%s", recorder.Code, tc.want, recorder.Body.String())
			var apiError struct {
				Code string `json:"code"`
			}
			mustDecodeJSON(t, recorder, &apiError)
			testkit.Requiref(t, apiError.Code == tc.wantCode, "unexpected error code: got=%q want=%q", apiError.Code, tc.wantCode)
			mustNoErr(t, mock.ExpectationsWereMet())
		})
	}
}

func TestQueryAppDatabaseQualifiesManagedPostgresHost(t *testing.T) {
	t.Parallel()

	stateStore, server, apiKey, app := setupAppConfigTestServer(t, model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
			User:     "demo",
			Password: "secret",
		},
	})

	db, mock, err := sqlmock.New()
	mustNoErr(t, err)
	defer db.Close()

	storedApp, err := stateStore.GetApp(app.ID)
	mustNoErr(t, err)
	bound, ok := firstManagedPostgresBinding(storedApp)
	testkit.Requiref(t, !(!ok || bound.Service.Spec.Postgres == nil), "expected managed postgres binding, got app=%+v", storedApp)
	expectedHost := bound.Service.Spec.Postgres.ServiceName + "." + runtime.NamespaceForTenant(app.TenantID) + ".svc.cluster.local"
	expectedDSN := "postgresql://demo:secret@" + expectedHost + ":5432/demo"
	server.openAppDatabase = func(driverName, dsn string) (*sql.DB, error) {
		testkit.Requiref(t, driverName == "pgx", "expected pgx driver, got %q", driverName)
		testkit.Requiref(t, dsn == expectedDSN, "expected dsn %q, got %q", expectedDSN, dsn)
		return db, nil
	}

	mock.ExpectBegin()
	mock.ExpectQuery("select 1").WillReturnRows(sqlmock.NewRows([]string{"one"}).AddRow(1))
	mock.ExpectCommit()

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/database/query", apiKey, map[string]any{
		"sql": "select 1",
	})
	mustStatus(t, recorder, http.StatusOK)

	var response struct {
		Host string `json:"host"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, response.Host == expectedHost, "expected host %q, got %q", expectedHost, response.Host)
	mustNoErr(t, mock.ExpectationsWereMet())
}

func TestQueryAppDatabaseQualifiesManagedPostgresDatabaseURL(t *testing.T) {
	t.Parallel()

	_, server, apiKey, app := setupAppConfigTestServer(t, model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Postgres: &model.AppPostgresSpec{
			Database:    "demo",
			User:        "demo",
			Password:    "secret",
			ServiceName: "demo-postgres",
		},
		Env: map[string]string{
			"DATABASE_URL": "postgresql+asyncpg://demo:secret@demo-postgres-rw:5432/demo",
		},
	})

	db, mock, err := sqlmock.New()
	mustNoErr(t, err)
	defer db.Close()

	expectedHost := "demo-postgres." + runtime.NamespaceForTenant(app.TenantID) + ".svc.cluster.local"
	expectedDSN := "postgresql://demo:secret@" + expectedHost + ":5432/demo"
	server.openAppDatabase = func(driverName, dsn string) (*sql.DB, error) {
		testkit.Requiref(t, driverName == "pgx", "expected pgx driver, got %q", driverName)
		testkit.Requiref(t, dsn == expectedDSN, "expected dsn %q, got %q", expectedDSN, dsn)
		return db, nil
	}

	mock.ExpectBegin()
	mock.ExpectQuery("select 1").WillReturnRows(sqlmock.NewRows([]string{"one"}).AddRow(1))
	mock.ExpectCommit()

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/database/query", apiKey, map[string]any{
		"sql": "select 1",
	})
	mustStatus(t, recorder, http.StatusOK)

	var response struct {
		Host string `json:"host"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, response.Host == expectedHost, "expected host %q, got %q", expectedHost, response.Host)
	mustNoErr(t, mock.ExpectationsWereMet())
}

func TestQueryAppDatabaseQualifiesManagedPostgresBaseServiceDatabaseURL(t *testing.T) {
	t.Parallel()

	_, server, apiKey, app := setupAppConfigTestServer(t, model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Postgres: &model.AppPostgresSpec{
			Database:    "demo",
			User:        "demo",
			Password:    "secret",
			ServiceName: "demo-postgres",
		},
		Env: map[string]string{
			"DATABASE_URL": "postgresql://demo:secret@demo-postgres:5432/demo",
		},
	})

	db, mock, err := sqlmock.New()
	mustNoErr(t, err)
	defer db.Close()

	expectedHost := "demo-postgres." + runtime.NamespaceForTenant(app.TenantID) + ".svc.cluster.local"
	expectedDSN := "postgresql://demo:secret@" + expectedHost + ":5432/demo"
	server.openAppDatabase = func(driverName, dsn string) (*sql.DB, error) {
		testkit.Requiref(t, driverName == "pgx", "expected pgx driver, got %q", driverName)
		testkit.Requiref(t, dsn == expectedDSN, "expected dsn %q, got %q", expectedDSN, dsn)
		return db, nil
	}

	mock.ExpectBegin()
	mock.ExpectQuery("select 1").WillReturnRows(sqlmock.NewRows([]string{"one"}).AddRow(1))
	mock.ExpectCommit()

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/database/query", apiKey, map[string]any{
		"sql": "select 1",
	})
	mustStatus(t, recorder, http.StatusOK)

	var response struct {
		Host string `json:"host"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, response.Host == expectedHost, "expected host %q, got %q", expectedHost, response.Host)
	mustNoErr(t, mock.ExpectationsWereMet())
}

func TestRequestAppInternalHTTPUsesEnvBackedHeader(t *testing.T) {
	t.Parallel()

	_, server, apiKey, app := setupAppConfigTestServer(t, model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Env: map[string]string{
			"SERVICE_KEY": "svc-secret-123",
		},
	})

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Requiref(t, r.Method == http.MethodGet, "unexpected method %s", r.Method)
		testkit.Requiref(t, r.URL.Path == "/admin/requests", "unexpected path %s", r.URL.Path)
		if got := r.URL.Query().Get("page"); got != "2" {
			t.Fatalf("expected page=2, got %q", got)
		}
		if got := r.URL.Query().Get("status"); got != "500" {
			t.Fatalf("expected status=500, got %q", got)
		}
		if got := r.Header.Get("X-Service-Key"); got != "svc-secret-123" {
			t.Fatalf("expected X-Service-Key from env, got %q", got)
		}
		w.Header().Set("Server-Timing", "admin;dur=7")
		_, _ = io.WriteString(w, `{"items":[{"id":"req_123"}]}`)
	}))
	defer backend.Close()

	backendURL, err := url.Parse(backend.URL)
	mustNoErr(t, err)
	backendTransport := backend.Client().Transport
	server.appRequestHTTPClient = &http.Client{
		Transport: diagnosticRoundTripFunc(func(req *http.Request) (*http.Response, error) {
			cloned := req.Clone(req.Context())
			cloned.URL.Scheme = backendURL.Scheme
			cloned.URL.Host = backendURL.Host
			cloned.Host = backendURL.Host
			return backendTransport.RoundTrip(cloned)
		}),
	}

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/request", apiKey, map[string]any{
		"method":           "GET",
		"path":             "/admin/requests",
		"query":            map[string][]string{"page": []string{"2"}, "status": []string{"500"}},
		"headers_from_env": map[string]string{"X-Service-Key": "SERVICE_KEY"},
	})
	mustStatus(t, recorder, http.StatusOK)

	var response struct {
		StatusCode   int    `json:"status_code"`
		ServerTiming string `json:"server_timing"`
		Body         string `json:"body"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, response.StatusCode == http.StatusOK, "expected upstream status 200, got %+v", response)
	testkit.Requiref(t, response.ServerTiming == "admin;dur=7", "expected server timing, got %+v", response)
	testkit.Requiref(t, strings.Contains(response.Body, `"req_123"`), "expected response body to include req_123, got %q", response.Body)
}
