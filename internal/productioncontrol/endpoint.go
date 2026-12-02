package productioncontrol

import (
	"context"
	"errors"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"time"

	"github.com/jackc/pgx/v5"
)

// LoadJournalEndpoint reads a separately mounted runtime configuration. It
// deliberately does not echo connection strings or filesystem error details.
func LoadJournalEndpoint(path string) (*pgx.ConnConfig, Approvers, string, error) {
	return loadJournalEndpoint(path, true)
}

// LoadJournalIntakeEndpoint is only for recording unsigned intent and its
// audit entry. Approval and execution still use LoadJournalEndpoint.
func LoadJournalIntakeEndpoint(path string) (*pgx.ConnConfig, string, error) {
	cfg, _, cluster, err := loadJournalEndpoint(path, false)
	return cfg, cluster, err
}

// LoadJournalProbeEndpoint loads the pinned connection settings for a probe
// that neither reads approvals nor acquires authority. It does not check SQL
// grants; the probe must verify the live database identity and permissions.
func LoadJournalProbeEndpoint(path string) (*pgx.ConnConfig, string, error) {
	cfg, _, cluster, err := loadJournalEndpoint(path, false)
	return cfg, cluster, err
}

func loadJournalEndpoint(path string, requireOwners bool) (*pgx.ConnConfig, Approvers, string, error) {
	if !filepath.IsAbs(path) {
		return nil, nil, "", errors.New("production journal requires an absolute path to its configuration")
	}
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() < 1 || info.Size() > 32<<10 {
		return nil, nil, "", errors.New("production journal configuration file is unavailable or invalid")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, nil, "", errors.New("could not open the production journal configuration")
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, (32<<10)+1))
	defer clear(raw)
	var settings struct {
		Cluster  string            `json:"cluster"`
		Database string            `json:"database"`
		Owners   map[string][]byte `json:"ownerPublicKeys"`
		Loopback string            `json:"loopbackAddress,omitempty"`
	}
	if err != nil || len(raw) > 32<<10 || decodeControlJSON(raw, &settings) != nil ||
		settings.Database == "" || !tokenPattern.MatchString(settings.Cluster) {
		return nil, nil, "", errors.New("production journal settings require an independent database and cluster")
	}
	if requireOwners && len(settings.Owners) == 0 {
		return nil, nil, "", errors.New("production journal settings require owner public keys")
	}
	cfg, err := pgx.ParseConfig(settings.Database)
	if err != nil || cfg.Host == "" || cfg.TLSConfig == nil || cfg.TLSConfig.InsecureSkipVerify ||
		cfg.TLSConfig.ServerName != cfg.Host || len(cfg.Fallbacks) != 0 {
		return nil, nil, "", errors.New("production journal requires one hostname-verified PostgreSQL TLS endpoint")
	}
	cfg.ConnectTimeout = 5 * time.Second
	if settings.Loopback != "" {
		if info.Mode().Perm()&0077 != 0 {
			return nil, nil, "", errors.New("production journal tunnel requires a private configuration file")
		}
		if err := BindPostgresLoopback(cfg, settings.Loopback); err != nil {
			return nil, nil, "", err
		}
	}
	if !requireOwners {
		return cfg, nil, settings.Cluster, nil
	}
	trusted := make(Approvers, len(settings.Owners))
	for id, key := range settings.Owners {
		trusted[id] = TrustedApprover{ClusterID: settings.Cluster, PublicKey: key}
	}
	return cfg, trusted, settings.Cluster, nil
}

// BindPostgresLoopback changes resolution, not the TLS identity or CA check.
// The configured port can reach a local authenticated tunnel to the provider.
func BindPostgresLoopback(cfg *pgx.ConnConfig, address string) error {
	ip, err := netip.ParseAddr(address)
	if err != nil || !ip.IsLoopback() || ip.Zone() != "" {
		return errors.New("PostgreSQL tunnel requires an explicit loopback address")
	}
	if cfg == nil || cfg.Host == "" || cfg.TLSConfig == nil || cfg.TLSConfig.InsecureSkipVerify ||
		cfg.TLSConfig.ServerName != cfg.Host || len(cfg.Fallbacks) != 0 {
		return errors.New("PostgreSQL tunnel requires one hostname-verified endpoint")
	}
	name := cfg.Host
	if _, err := netip.ParseAddr(name); err == nil {
		return errors.New("PostgreSQL tunnel still requires the enrolled TLS hostname")
	}
	cfg.LookupFunc = func(_ context.Context, host string) ([]string, error) {
		if host != name {
			return nil, errors.New("PostgreSQL tunnel is bound to the enrolled TLS hostname")
		}
		return []string{ip.String()}, nil
	}
	return nil
}
