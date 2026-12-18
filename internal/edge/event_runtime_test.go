package edge

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/netip"
	"path/filepath"
	"time"

	"fugue/internal/config"
	"log"
	"os"
	"os/signal"
	"syscall"
	"testing"
)

// TestMain keeps the private Service and flow-control state out of a public
// experiment API. Ordinary go test invocations never start the loopback lab.
func TestMain(m *testing.M) {
	if len(os.Args) < 2 || os.Args[1] != "qualify-event-plane" {
		os.Exit(m.Run())
	}
	if len(os.Args) != 4 {
		log.Fatal("usage: edge-event.test qualify-event-plane DIRECTORY LOOPBACK:PORT")
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	err := runEventQualification(ctx, config.EdgeFromEnv(), RouteBundleSourceFromEnv(), log.Default(), os.Args[2], os.Args[3])
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

// runEventQualification exercises an independent proxy and policy process.
// It never registers a Worker, updates Kubernetes or publishes readiness.
func runEventQualification(ctx context.Context, cfg config.EdgeConfig, source RouteBundleSourceConfig, logger *log.Logger, root, address string) error {
	listen, err := netip.ParseAddrPort(address)
	if err != nil || !listen.Addr().IsLoopback() || listen.Port() == 0 {
		return errors.New("an explicit loopback listener is required")
	}
	if !filepath.IsAbs(root) || cfg.EdgeID == "" || cfg.EdgeGroupID == "" || source.VerifierKeyringFile == "" ||
		cfg.Draining || cfg.CachePath == "" {
		return errors.New("missing Edge identity, signed publication or endpoint authority")
	}
	s := NewServiceWithEdgeSources(cfg, source, InventoryProducerConfig{}, logger)
	s.flows.streamBytes = eventBufferBytes
	s.flows.sample = eventResources
	if r := s.flows.sample(); r.containerLimit <= 0 || r.containerUsed < 0 {
		return errors.New("qualification requires a finite shared memory cgroup")
	}
	if err := s.reserveHostedRoutesOnRestart(); err != nil {
		return err
	}
	key, err := readBoundedPrivateFile(filepath.Join(root, "endpoint.pub"), ed25519.PublicKeySize)
	if err != nil || len(key) != ed25519.PublicKeySize {
		return errors.New("invalid endpoint verification key")
	}
	ca, err := readBoundedPrivateFile(filepath.Join(root, "ca.pem"), 1<<20)
	if err != nil || !x509.NewCertPool().AppendCertsFromPEM(ca) {
		return errors.New("invalid endpoint trust root")
	}
	plane, err := s.loadEventSnapshot(root, key, ca, time.Now())
	if err != nil {
		return err
	}
	pem, err := readBoundedPrivateFile(filepath.Join(root, "tls.pem"), 1<<20)
	if err != nil {
		return err
	}
	defer zeroBytes(pem)
	pair, err := tls.X509KeyPair(pem, pem)
	if err != nil {
		return err
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return err
	}
	now := time.Now()
	for _, pool := range plane.pools {
		if now.Before(leaf.NotBefore) || !now.Before(leaf.NotAfter) || leaf.VerifyHostname(pool.route.Hostname) != nil {
			return errors.New("listener certificate does not cover the authorized route")
		}
	}
	dir, err := os.MkdirTemp("", "fugue-event-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	if err := plane.stage(dir, listen, ca, pem); err != nil {
		return err
	}
	return plane.run(ctx, dir, func() error {
		// An immutable generation may refresh leases for its exact pools.
		// Changing an endpoint, key or certificate requires a new generation.
		if !time.Now().Before(leaf.NotAfter) {
			return errors.New("listener certificate expired")
		}
		next, err := s.loadEventSnapshot(root, key, ca, time.Now())
		if err != nil {
			return err
		}
		if !plane.refresh(next) {
			return errors.New("endpoint generation changed")
		}
		for name, expected := range map[string][]byte{"ca.pem": ca, "tls.pem": pem, "endpoint.pub": key} {
			fresh, err := readBoundedPrivateFile(filepath.Join(root, name), 1<<20)
			if err != nil || !bytes.Equal(fresh, expected) {
				return errors.New("TLS or endpoint trust generation changed")
			}
		}
		return nil
	})
}

// The network proxy and policy process share the same memory controller.
// A Go soft limit only describes the Go heap, never the combined budget.
func eventResources() edgeFlowResources {
	r := sampleEdgeFlowResources()
	r.memoryLimit, r.memoryUsed = r.containerLimit, r.containerUsed
	if r.memoryLimit <= 0 || r.memoryUsed < 0 {
		r.memoryLimit, r.memoryUsed = 0, 0
	}
	return r
}

func (p *eventPlane) stage(dir string, listener netip.AddrPort, ca, pem []byte) error {
	cfg, err := p.render(listener)
	if err != nil {
		return err
	}
	for name, data := range map[string][]byte{"meter.lua": eventMeter, "haproxy.cfg": []byte(cfg), "ca.pem": ca, "tls.pem": pem} {
		if err := os.WriteFile(dir+"/"+name, data, 0600); err != nil {
			return err
		}
	}
	return nil
}
