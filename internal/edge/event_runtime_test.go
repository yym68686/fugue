package edge

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/edgegroupfront"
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

func (s *Service) loadEventSnapshot(root string, key ed25519.PublicKey, ca []byte, now time.Time) (*eventPlane, error) {
	raw, err := readBoundedPrivateFile(s.Config.CachePath, 16<<20)
	if err != nil {
		return nil, err
	}
	var cache cacheFile
	if err := json.Unmarshal(raw, &cache); err != nil {
		return nil, err
	}
	if cache.Candidate || s.validateCachedRouteSource(cache) != nil || s.verifyBundle(cache.Bundle, now) != nil ||
		!cache.Bundle.ValidUntil.After(now) {
		return nil, errors.New("need a current signed Edge control publication")
	}
	pub := routePublicationFromCache(cache)
	current, previous := s.currentRoutePublicationAndBundle()
	if previous == nil || previous.Version != cache.Bundle.Version {
		if err := validateRoutePublicationAdvance(current, pub); err != nil {
			return nil, err
		}
		if err := validateNonCatastrophicGroupBundle(previous, cache.Bundle, pub.RecoveryEpoch > current.RecoveryEpoch); err != nil {
			return nil, err
		}
	} else if previous.Signature != cache.Bundle.Signature || current != pub {
		return nil, errors.New("publication identity changed without advancing")
	}
	if s.RouteBundleSource.CandidateURL != "" {
		selection, err := s.selectRouteBundleSource()
		if err != nil || selection.candidate || selection.reporterInactive || selection.privatePrewarm ||
			validateRouteBundleActivationBinding(selection, pub) != nil || s.validateRouteBundleSourceSelection(selection) != nil {
			return nil, errors.New("route publication does not match the selected Worker")
		}
	}
	raw, err = readBoundedPrivateFile(filepath.Join(root, "endpoints.json"), 1<<20)
	if err != nil {
		return nil, err
	}
	var grants []eventGrant
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&grants) != nil || decoder.Decode(new(any)) != io.EOF {
		return nil, errors.New("invalid endpoint grants")
	}
	if previous == nil || previous.Version != cache.Bundle.Version {
		s.recordSyncSuccessWithPublication(cache.Bundle, "", now, false, pub)
	}
	return s.newEventPlane(grants, key, ca, now)
}

func (p *eventPlane) run(ctx context.Context, dir string, refresh func() error) error {
	path := filepath.Join(dir, "policy.sock")
	sock, err := net.Listen("unix", path)
	if err != nil {
		return err
	}
	defer sock.Close()
	if err = os.Chmod(path, 0600); err != nil {
		return err
	}
	srv := &http.Server{Handler: p, ReadTimeout: 4 * time.Second, WriteTimeout: 4 * time.Second,
		IdleTimeout: 10 * time.Second, MaxHeaderBytes: 4096}
	defer srv.Close()
	stopped := make(chan error, 1)
	go func() { stopped <- srv.Serve(sock) }()
	proxy := exec.Command("haproxy", "-db", "-f", "haproxy.cfg")
	proxy.Dir = dir
	proxy.Env = []string{"FUGUE_POLICY_SOCKET=" + path}
	proxy.Stderr = os.Stderr
	if err := proxy.Start(); err != nil {
		return err
	}
	exited := make(chan error, 1)
	go func() { exited <- proxy.Wait() }()
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	var cause error
	for cause == nil {
		select {
		case err := <-exited:
			return fmt.Errorf("event proxy exited with %d outstanding grants (%v)", p.stopAdmission(), err)
		case err := <-stopped:
			cause = fmt.Errorf("policy listener stopped: %w", err)
		case <-ctx.Done():
			cause = ctx.Err()
		case <-tick.C:
			cause = refresh()
		}
	}
	// Keep receipt delivery alive while draining. Stopping the process
	// before the last receipt could erase a successful origin dispatch.
	deadline := time.NewTimer(edgegroupfront.WorkerDrainLimit)
	defer deadline.Stop()
	tick.Reset(100 * time.Millisecond)
	for p.stopAdmission() != 0 {
		select {
		case <-tick.C:
		case err := <-exited:
			return fmt.Errorf("proxy exited with unconfirmed streams during drain (%v)", err)
		case <-deadline.C:
			_ = proxy.Process.Kill()
			<-exited
			return errors.New("event drain expired with outstanding grants")
		}
	}
	_ = proxy.Process.Signal(syscall.SIGUSR1)
	select {
	case err := <-exited:
		if err != nil {
			return err
		}
	case <-deadline.C:
		_ = proxy.Process.Kill()
		<-exited
		return errors.New("proxy failed to exit after drain")
	}
	return cause
}

func (p *eventPlane) stopAdmission() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.draining = true
	return int(atomic.LoadInt64(&p.service.activeProxyRequests))
}
