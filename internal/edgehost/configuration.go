package edgehost

import (
	"encoding/json"
	"errors"
	"io/fs"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

// Configuration is the digest Fleet signs for the next generation. Turning
// off a role never reads, moves or deletes the incoming launch credentials.
// An empty generation has no service inputs, even when a next version is ready.
func Configuration(dir, role, engine string) (string, error) {
	if engine == "off" && (role == "edge" || role == "dns") {
		return digest([]byte("{}")), nil
	}
	return installedConfiguration(dir, role, engine)
}

// Always inspect the actual generation. In particular, a disabled generation
// must contain no launch inputs even if its selection says "off".
func installedConfiguration(dir, role, engine string) (string, error) {
	if role != "edge" && role != "dns" {
		return "", errors.New("invalid role")
	}
	files := map[string]string{}
	total := int64(0)
	for _, entry := range []string{role + ".env", "authority", "identity", "budget.conf"} {
		root := filepath.Join(dir, entry)
		if _, err := os.Lstat(root); os.IsNotExist(err) {
			if engine == "off" || entry == "identity" && role == "dns" {
				continue
			}
			return "", errors.New("missing generation inputs")
		}
		if engine == "off" {
			return "", errors.New("a disabled role cannot have a launch configuration")
		}
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			fi, err := d.Info()
			if err != nil || fi.Mode().Perm()&0022 != 0 {
				return errors.New("unsafe generation input")
			}
			if d.IsDir() {
				return nil
			}
			if !fi.Mode().IsRegular() || len(files) >= 4096 {
				return errors.New("invalid generation input")
			}
			total += fi.Size()
			if total > 32<<20 {
				return errors.New("oversized configuration")
			}
			name, err := filepath.Rel(dir, path)
			if err != nil {
				return err
			}
			hash, err := fileHash(path, 1<<20)
			if err != nil {
				return err
			}
			files[filepath.ToSlash(name)] = hash
			return nil
		})
		if err != nil {
			return "", err
		}
	}
	if engine != "off" {
		if err := checkEnvironment(dir, role, engine); err != nil {
			return "", err
		}
		raw, err := os.ReadFile(filepath.Join(dir, "budget.conf"))
		if err != nil {
			return "", err
		}
		ceiling, ok := strings.CutPrefix(string(raw), "[Service]\nMemoryMax=")
		value, err := strconv.ParseUint(strings.TrimSuffix(ceiling, "\n"), 10, 63)
		if !ok || err != nil || value == 0 || strconv.FormatUint(value, 10)+"\n" != ceiling {
			return "", errors.New("expected a finite per-role MemoryMax in bytes")
		}
	}
	encoded, _ := json.Marshal(files)
	return digest(encoded), nil
}

var envKey = regexp.MustCompile("^FUGUE_[A-Z0-9_]+$")

func checkEnvironment(dir, role, engine string) error {
	raw, err := os.ReadFile(filepath.Join(dir, role+".env"))
	if err != nil {
		return err
	}
	env := map[string]string{}
	for line := range strings.SplitSeq(string(raw), "\n") {
		if line == "" {
			continue
		}
		name, v, ok := strings.Cut(line, "=")
		_, dup := env[name]
		if !ok || dup || !envKey.MatchString(name) || v == "" || strings.ContainsAny(v, " \t\r\\\"'\x00") {
			return errors.New("invalid service environment")
		}
		env[name] = v
	}
	if !strings.HasPrefix(env["FUGUE_API_URL"], "https://") {
		return errors.New("missing HTTPS control endpoint")
	}
	if role == "dns" {
		if engine != "dns" || env["FUGUE_DNS_BOOTSTRAP_IP"] == "" || env["FUGUE_DNS_BOOTSTRAP_CA_FILE"] == "" {
			return errors.New("missing DNS control bootstrap")
		}
		return listenerPair(env["FUGUE_DNS_TCP_ADDR"], env["FUGUE_DNS_UDP_ADDR"], 53, 53)
	}
	if engine != "worker" && engine != "haproxy" || env["FUGUE_HOST_ENGINE"] != "serve-"+engine {
		return errors.New("unexpected Edge engine")
	}
	for _, name := range []string{"CORE_BOOTSTRAP_IP", "CORE_BOOTSTRAP_CA_FILE", "ROUTE_BUNDLE_URL", "ROUTE_BUNDLE_BOOTSTRAP_IP", "ROUTE_BUNDLE_BOOTSTRAP_CA_FILE", "ROUTE_BUNDLE_VERIFIER_KEYRING_FILE"} {
		if env["FUGUE_EDGE_"+name] == "" {
			return errors.New("missing Edge control bootstrap")
		}
	}
	gateway := env["FUGUE_EDGE_SERVICE_GATEWAY_DIR"]
	if gateway == "" {
		if env["FUGUE_EDGE_ROUTE_BUNDLE_TOKEN_FILE"] == "" {
			return errors.New("missing Edge route reader")
		}
	} else {
		if gateway != "/var/lib/fugue-host/edge/selected/authority/gateway" || env["FUGUE_EDGE_ROUTE_BUNDLE_TOKEN_FILE"] != "" {
			return errors.New("gateway reader needs only the selected mutual TLS identity")
		}
		for _, file := range []string{"identity.pem", "ca.pem", "gateway.json"} {
			if _, err := fileHash(filepath.Join(dir, "authority", "gateway", file), 1<<20); err != nil {
				return errors.New("missing paired gateway inputs")
			}
		}
	}
	for _, name := range []string{"edge_id", "edge_group_id", "slot", "instance_uid", "release_epoch"} {
		if _, err := fileHash(filepath.Join(dir, "identity", name), 512); err != nil {
			return errors.New("missing Edge identity")
		}
	}
	return listenerPair(env["FUGUE_HOST_LISTEN"], env["FUGUE_EDGE_CADDY_HTTP_LISTEN_ADDR"], 443, 80)
}

func listenerPair(a, b string, first, second uint16) error {
	x, err := netip.ParseAddrPort(a)
	y, err2 := netip.ParseAddrPort(b)
	if err != nil || err2 != nil || x.Port() != first || y.Port() != second || x.Addr() != y.Addr() || x.Addr().Zone() != "" || x.Addr().Is4In6() {
		return errors.New("invalid role listener pair")
	}
	return nil
}
