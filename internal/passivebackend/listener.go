// Package passivebackend attaches the Passive ASN read-only TLS listener to
// serving binaries. It never participates in their business readiness.
package passivebackend

import (
	"context"
	"errors"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"fugue/internal/observationdiagnostics"
)

// StartBackendFromEnv starts the optional dedicated diagnostic listener. It
// never exposes the business or health mux. Leave all six settings unset
// when a workload has not been enrolled for Passive ASN.
func StartBackendFromEnv(role string, handler http.Handler, report func(error)) (func(), error) {
	return startBackend(os.Getenv, role, handler, report)
}

func startBackend(getenv func(string) string, role string, handler http.Handler, report func(error)) (func(), error) {
	ip := getenv("FUGUE_PASSIVE_ASN_DIAGNOSTIC_POD_IP")
	port := getenv("FUGUE_PASSIVE_ASN_DIAGNOSTIC_PORT")
	dir := getenv("FUGUE_PASSIVE_ASN_DIAGNOSTIC_CREDENTIAL_DIR")
	trust := getenv("FUGUE_PASSIVE_ASN_DIAGNOSTIC_CA_FILE")
	namespace := getenv("FUGUE_PASSIVE_ASN_DIAGNOSTIC_POD_NAMESPACE")
	uid := getenv("FUGUE_PASSIVE_ASN_DIAGNOSTIC_POD_UID")
	if ip == "" && port == "" && dir == "" && trust == "" && namespace == "" && uid == "" {
		return func() {}, nil
	}
	addr, addrErr := netip.ParseAddr(ip)
	number, portErr := strconv.ParseUint(port, 10, 16)
	if addrErr != nil || portErr != nil || number == 0 || strconv.FormatUint(number, 10) != port ||
		addr.Zone() != "" || addr.Is4In6() || (!addr.IsGlobalUnicast() && !addr.IsLoopback()) ||
		!filepath.IsAbs(dir) || filepath.Clean(dir) != dir || dir == string(filepath.Separator) ||
		!filepath.IsAbs(trust) || filepath.Clean(trust) != trust || trust == string(filepath.Separator) {
		return nil, errors.New("invalid Passive ASN diagnostic listener configuration")
	}
	bind := netip.AddrPortFrom(addr, uint16(number))
	server, listener, err := observationdiagnostics.ListenWithTrust(bind.String(), dir, trust, namespace, uid, role, handler)
	if err != nil {
		return nil, err
	}
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) && report != nil {
			report(errors.New("Passive ASN diagnostic listener stopped"))
		}
	}()
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			_ = server.Close()
		}
	}, nil
}
