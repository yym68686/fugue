package edge

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"

	"fugue/internal/edgegroupfront"
)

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
	stopped := make(chan error, 2)
	proxy := exec.Command("haproxy", "-db", "-f", "haproxy.cfg")
	proxy.Dir = dir
	proxy.Env = []string{}
	if len(p.pools) > 0 {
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
		go func() { stopped <- srv.Serve(sock) }()
		proxy.Env = append(proxy.Env, "FUGUE_POLICY_SOCKET="+path)
	}
	if p.host && len(p.pools) > 0 {
		progressPath := filepath.Join(dir, "progress.sock")
		progress, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Name: progressPath, Net: "unixgram"})
		if err != nil {
			return err
		}
		defer progress.Close()
		if err := os.Chmod(progressPath, 0600); err != nil {
			return err
		}
		proxy.Env = append(proxy.Env, "FUGUE_PROGRESS_SOCKET="+progressPath)
		// Keep the socket receiver independent of disk latency. Coalesce
		// cumulative checkpoints without ever delaying a terminal receipt.
		go p.collectProgress(progress)
	}
	if p.host {
		worker, err := net.Listen("unix", filepath.Join(dir, "worker.sock"))
		if err != nil {
			return err
		}
		defer worker.Close()
		if err = os.Chmod(filepath.Join(dir, "worker.sock"), 0600); err != nil {
			return err
		}
		var protocols http.Protocols
		protocols.SetHTTP1(true)
		protocols.SetUnencryptedHTTP2(true)
		compat := &http.Server{
			Protocols: &protocols, Handler: http.HandlerFunc(p.serveWorker),
			ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second,
		}
		defer compat.Close()
		go func() {
			if e := compat.Serve(worker); e != nil && !errors.Is(e, http.ErrServerClosed) {
				stopped <- e
			}
		}()
		if len(p.pools) > 0 {
			proxy.Env = append(proxy.Env, "FUGUE_COMPAT=1")
			if p.service.hostDiscovery != nil {
				proxy.Env = append(proxy.Env, "FUGUE_PUBLIC_PROBE=1")
			}
		}
	}
	proxy.Stderr = os.Stderr
	if err := proxy.Start(); err != nil {
		return err
	}
	exited := make(chan error, 1)
	go func() { exited <- proxy.Wait() }()
	monitor, stop := context.WithCancel(ctx)
	defer stop()
	if p.host && p.service.heartbeatEnabled() {
		go p.watchHostListener(monitor)
	}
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
	stop()
	// Keep receipt delivery alive while draining. Stopping the process
	// before the last receipt could erase a successful origin dispatch.
	var deadline <-chan time.Time
	if !p.host {
		// Qualification owns all synthetic clients. A live host needs
		// a separate, proven retirement decision before any forced stop.
		timer := time.NewTimer(edgegroupfront.WorkerDrainLimit)
		defer timer.Stop()
		deadline = timer.C
	}
	tick.Reset(100 * time.Millisecond)
	for p.stopAdmission() != 0 {
		select {
		case <-tick.C:
		case err := <-exited:
			return fmt.Errorf("proxy exited with unconfirmed streams during drain (%v)", err)
		case <-deadline:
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
	case <-deadline:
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
	return p.inWorker + int(atomic.LoadInt64(&p.service.activeProxyRequests))
}
