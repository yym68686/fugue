package postgreswitness

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"testing"

	"fugue/internal/model"

	"fugue/internal/testkit"
	"github.com/jackc/pgx/v5"
)

type fakeManagedPostgresPrimarySQLConnection struct {
	query  string
	row    pgx.Row
	closed bool
}

func (c *fakeManagedPostgresPrimarySQLConnection) QueryRow(_ context.Context, query string, _ ...any) pgx.Row {
	c.query = query
	return c.row
}

func (c *fakeManagedPostgresPrimarySQLConnection) Close(context.Context) error {
	c.closed = true
	return nil
}

type fakeManagedPostgresPrimarySQLRow struct {
	inRecovery          bool
	transactionReadOnly string
	serverAddress       string
	err                 error
}

func (r fakeManagedPostgresPrimarySQLRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	if len(dest) != 3 {
		return fmt.Errorf("unexpected readiness scan destination count %d", len(dest))
	}
	inRecovery, ok := dest[0].(*bool)
	if !ok {
		return fmt.Errorf("unexpected recovery scan destination %T", dest[0])
	}
	transactionReadOnly, ok := dest[1].(*string)
	if !ok {
		return fmt.Errorf("unexpected transaction mode scan destination %T", dest[1])
	}
	serverAddress, ok := dest[2].(*string)
	if !ok {
		return fmt.Errorf("unexpected server address scan destination %T", dest[2])
	}
	*inRecovery = r.inRecovery
	*transactionReadOnly = r.transactionReadOnly
	*serverAddress = r.serverAddress
	return nil
}

func TestManagedPostgresReplicationLSNConverged(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		primary    string
		standby    string
		inRecovery bool
		want       bool
		wantErr    bool
	}{
		{name: "equal", primary: "0/16B6C50", standby: "0/16B6C50", inRecovery: true, want: true},
		{name: "standby ahead", primary: "0/16B6C50", standby: "0/16B6D00", inRecovery: true, want: true},
		{name: "standby behind", primary: "1/00000010", standby: "0/FFFFFFFF", inRecovery: true, want: false},
		{name: "promoted target", primary: "0/16B6C50", standby: "0/16B6C50", wantErr: true},
		{name: "missing replay lsn", primary: "0/16B6C50", standby: "", inRecovery: true, want: false},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			got, err := ReplicationConverged(test.primary, test.standby, test.inRecovery)
			if (err != nil) != test.wantErr {
				t.Fatalf("convergence error = %v, wantErr=%t", err, test.wantErr)
			}
			testkit.Requiref(t, got == test.want, "convergence = %t, want %t", got, test.want)
		})
	}
}

func TestManagedPostgresPodDatabaseURLHandlesIPv6AndEscapesCredentials(t *testing.T) {
	t.Parallel()

	raw := ReplicationURL("2001:db8::10", model.AppPostgresSpec{
		Database: "example db",
		User:     "example/user",
		Password: "secret:@/value",
	})
	parsed, err := url.Parse(raw)
	testkit.NoErrf(t, err, "parse database URL: %v", err)
	testkit.Requiref(t, !(parsed.Host != "[2001:db8::10]:5432" || parsed.Path != "/example db"), "unexpected database URL target: host=%q path=%q", parsed.Host, parsed.Path)
	if parsed.User.Username() != "example/user" {
		t.Fatalf("unexpected database URL user %q", parsed.User.Username())
	}
	password, ok := parsed.User.Password()
	testkit.Require(t, !(!ok || password != "secret:@/value"), "database URL password did not round-trip")
	testkit.Requiref(t, !(parsed.Query().Get("sslmode") != "disable" || parsed.Query().Get("connect_timeout") != "5"), "unexpected database URL query %q", parsed.RawQuery)
}

func TestManagedPostgresServiceDatabaseURLUsesReadinessApplicationName(t *testing.T) {
	t.Parallel()

	raw := readinessURL("demo-postgres-rw.tenant-demo.svc", model.AppPostgresSpec{
		Database: "demo",
		User:     "demo",
		Password: "secret",
	})
	parsed, err := url.Parse(raw)
	testkit.NoErrf(t, err, "parse database URL: %v", err)
	testkit.Requiref(t, parsed.Host == "demo-postgres-rw.tenant-demo.svc:5432", "unexpected primary readiness host %q", parsed.Host)
	if got := parsed.Query().Get("application_name"); got != "fugue-controller-primary-readiness" {
		t.Fatalf("unexpected readiness application_name %q", got)
	}
}

func TestProbeManagedPostgresPrimarySQLUsesDirectWritableSessionEvidence(t *testing.T) {
	t.Parallel()

	connection := &fakeManagedPostgresPrimarySQLConnection{
		row: fakeManagedPostgresPrimarySQLRow{
			serverAddress:       "10.42.0.22",
			transactionReadOnly: "off",
		},
	}
	var databaseURL string
	connect := func(_ context.Context, gotDatabaseURL string) (Connection, error) {
		databaseURL = gotDatabaseURL
		return connection, nil
	}
	err := ProbePrimary(
		context.Background(), connect,
		"demo-postgres-rw.tenant-demo.svc",
		"10.42.0.22",
		model.AppPostgresSpec{Database: "demo", User: "demo", Password: "secret"},
	)
	testkit.NoErrf(t, err, "writable direct pgx session must pass readiness: %v", err)
	testkit.Require(t, connection.closed, "expected readiness probe to close its pgx connection")
	testkit.Requiref(t, strings.TrimSpace(connection.query) == strings.TrimSpace(primaryReadinessQuery), "unexpected readiness query %q", connection.query)
	testkit.Requiref(t, !(!strings.Contains(connection.query, "host(inet_server_addr())") ||
		!strings.Contains(connection.query, "current_setting('transaction_read_only')")), "readiness query must verify unmasked server identity and direct session write mode: %q", connection.query)
	parsed, err := url.Parse(databaseURL)
	testkit.NoErrf(t, err, "parse readiness database URL: %v", err)
	testkit.Requiref(t, parsed.Hostname() == "demo-postgres-rw.tenant-demo.svc", "readiness probe did not connect through the -rw service: %q", parsed.Host)
}

func TestValidateManagedPostgresPrimarySQL(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		serverAddress   string
		expectedPodIP   string
		transactionMode string
		inRecovery      bool
		wantError       string
	}{
		{name: "ready", serverAddress: "10.42.0.22", expectedPodIP: "10.42.0.22", transactionMode: "off"},
		{name: "postgres ipv4 cidr", serverAddress: "10.42.0.22/32", expectedPodIP: "10.42.0.22", transactionMode: "off"},
		{name: "canonical ipv6", serverAddress: "2001:db8::22", expectedPodIP: "2001:0db8:0:0:0:0:0:22", transactionMode: "OFF"},
		{name: "postgres ipv6 cidr", serverAddress: "2001:db8::22/128", expectedPodIP: "2001:0db8:0:0:0:0:0:22", transactionMode: "off"},
		{name: "wrong endpoint", serverAddress: "10.42.0.21", expectedPodIP: "10.42.0.22", transactionMode: "off", wantError: "instead of target primary"},
		{name: "invalid server address", serverAddress: "10.42.0.22/not-a-mask", expectedPodIP: "10.42.0.22", transactionMode: "off", wantError: "instead of target primary"},
		{name: "still standby", serverAddress: "10.42.0.22", expectedPodIP: "10.42.0.22", transactionMode: "off", inRecovery: true, wantError: "still in recovery"},
		{name: "read only", serverAddress: "10.42.0.22", expectedPodIP: "10.42.0.22", transactionMode: "on", wantError: "transaction_read_only=on"},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			err := validatePrimary(test.serverAddress, test.expectedPodIP, test.transactionMode, test.inRecovery)
			if test.wantError == "" {
				testkit.NoErrf(t, err, "ready SQL validation failed: %v", err)
				return
			}
			if err == nil || !strings.Contains(err.Error(), test.wantError) {
				t.Fatalf("SQL validation error = %v, want substring %q", err, test.wantError)
			}
		})
	}
}
