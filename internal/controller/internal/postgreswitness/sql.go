package postgreswitness

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"fugue/internal/model"

	"github.com/jackc/pgx/v5"
)

const primaryReadinessQuery = `
SELECT pg_is_in_recovery(), current_setting('transaction_read_only'), COALESCE(host(inet_server_addr()), '')
`

type Connection interface {
	QueryRow(context.Context, string, ...any) pgx.Row
	Close(context.Context) error
}

type Connect func(context.Context, string) (Connection, error)

func ReplicationURL(podIP string, postgres model.AppPostgresSpec) string {
	return databaseURL(podIP, postgres, "fugue-controller-replication-gate")
}

func readinessURL(serviceHost string, postgres model.AppPostgresSpec) string {
	return databaseURL(serviceHost, postgres, "fugue-controller-primary-readiness")
}

func databaseURL(host string, postgres model.AppPostgresSpec, applicationName string) string {
	databaseURL := &url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(strings.TrimSpace(postgres.User), postgres.Password),
		Host:   net.JoinHostPort(strings.TrimSpace(host), "5432"),
		Path:   "/" + strings.TrimSpace(postgres.Database),
	}
	query := databaseURL.Query()
	query.Set("application_name", strings.TrimSpace(applicationName))
	query.Set("connect_timeout", "5")
	query.Set("sslmode", "disable")
	databaseURL.RawQuery = query.Encode()
	return databaseURL.String()
}

func ReplicationConverged(primaryLSN, standbyReplayLSN string, standbyInRecovery bool) (bool, error) {
	if !standbyInRecovery {
		return false, fmt.Errorf("managed postgres switchover target is not a streaming standby")
	}
	if strings.TrimSpace(standbyReplayLSN) == "" {
		return false, nil
	}
	primary, err := parsePostgresLSN(primaryLSN)
	if err != nil {
		return false, fmt.Errorf("parse managed postgres primary LSN %q: %w", primaryLSN, err)
	}
	standby, err := parsePostgresLSN(standbyReplayLSN)
	if err != nil {
		return false, fmt.Errorf("parse managed postgres standby replay LSN %q: %w", standbyReplayLSN, err)
	}
	return standby >= primary, nil
}

func parsePostgresLSN(value string) (uint64, error) {
	parts := strings.Split(strings.TrimSpace(value), "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return 0, fmt.Errorf("invalid PostgreSQL LSN")
	}
	high, err := strconv.ParseUint(parts[0], 16, 32)
	if err != nil {
		return 0, fmt.Errorf("parse high word: %w", err)
	}
	low, err := strconv.ParseUint(parts[1], 16, 32)
	if err != nil {
		return 0, fmt.Errorf("parse low word: %w", err)
	}
	return high<<32 | low, nil
}

func ProbePrimary(ctx context.Context, connect Connect, serviceHost, expectedPodIP string, postgres model.AppPostgresSpec) error {
	if strings.TrimSpace(postgres.Database) == "" || strings.TrimSpace(postgres.User) == "" || postgres.Password == "" {
		return fmt.Errorf("managed postgres credentials are incomplete")
	}
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn, err := connectSQL(probeCtx, connect, readinessURL(serviceHost, postgres))
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer CloseConnection(conn)

	var inRecovery bool
	var transactionReadOnly string
	var serverAddress string
	if err := conn.QueryRow(probeCtx, primaryReadinessQuery).Scan(&inRecovery, &transactionReadOnly, &serverAddress); err != nil {
		return fmt.Errorf("query readiness: %w", err)
	}
	return validatePrimary(serverAddress, expectedPodIP, transactionReadOnly, inRecovery)
}

func CloseConnection(conn interface{ Close(context.Context) error }) {
	if conn == nil {
		return
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = conn.Close(closeCtx)
}

func validatePrimary(serverAddress, expectedPodIP, transactionReadOnly string, inRecovery bool) error {
	if !serverMatchesPodIP(serverAddress, expectedPodIP) {
		return fmt.Errorf("service connected to %s instead of target primary %s", strings.TrimSpace(serverAddress), strings.TrimSpace(expectedPodIP))
	}
	if inRecovery {
		return fmt.Errorf("database system is still in recovery")
	}
	if !strings.EqualFold(strings.TrimSpace(transactionReadOnly), "off") {
		return fmt.Errorf("transaction_read_only=%s", strings.TrimSpace(transactionReadOnly))
	}
	return nil
}

func serverMatchesPodIP(serverAddress, expectedPodIP string) bool {
	serverIP := net.ParseIP(strings.TrimSpace(serverAddress))
	if serverIP == nil {
		parsedIP, _, err := net.ParseCIDR(strings.TrimSpace(serverAddress))
		if err != nil {
			return false
		}
		serverIP = parsedIP
	}
	expectedIP := net.ParseIP(strings.TrimSpace(expectedPodIP))
	return expectedIP != nil && serverIP.Equal(expectedIP)
}

func PrimaryContinuity(ctx context.Context, connect Connect, host, podIP string, postgres model.AppPostgresSpec, observeSync bool) (started, synchronousStandbys string, err error) {
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn, err := connectSQL(probeCtx, connect, readinessURL(host, postgres))
	if err != nil {
		return "", "", fmt.Errorf("RW service SQL probe: %w", err)
	}
	defer CloseConnection(conn)
	var recovery bool
	var readOnly, address string
	query := `SELECT pg_is_in_recovery(), current_setting('transaction_read_only'), COALESCE(host(inet_server_addr()), ''), pg_postmaster_start_time()::text`
	fields := []any{&recovery, &readOnly, &address, &started}
	if observeSync {
		query += `, current_setting('synchronous_standby_names')`
		fields = append(fields, &synchronousStandbys)
	}
	err = conn.QueryRow(probeCtx, query).Scan(fields...)
	if err != nil {
		return "", "", err
	}
	if err := validatePrimary(address, podIP, readOnly, recovery); err != nil {
		return "", "", err
	}
	if started == "" {
		return "", "", fmt.Errorf("missing PostgreSQL postmaster start witness")
	}
	return started, synchronousStandbys, nil
}

func connectSQL(ctx context.Context, connect Connect, url string) (Connection, error) {
	if connect != nil {
		return connect(ctx, url)
	}
	return pgx.Connect(ctx, url)
}
