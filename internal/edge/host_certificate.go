package edge

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"fugue/internal/lkgcache"
	"fugue/internal/model"
	"k8s.io/apimachinery/pkg/util/validation"
)

// HAProxy can keep an existing connection alive after removing its
// certificate. Fence new Worker requests and direct claims on that
// connection as well. Only staged host listeners have this table.
func (p *eventPlane) acceptsTLS(host string, now time.Time) bool {
	if p.listenerTLS == nil {
		return true
	}
	return p.listenerTLS.Load().current(host, now) != nil
}

// Startup can overlap a certificate update. Probe the current listener
// snapshot, not a name pinned for the lifetime of the process.
func (p *eventPlane) watchHostListener(ctx context.Context) {
	wait := 25 * time.Millisecond
	for ctx.Err() == nil {
		table := p.listenerTLS.Load()
		if table != nil {
			for host, leaf := range *table {
				if probeTCP(ctx, p.listener, host, leaf) == nil && p.listenerTLS.Load() == table {
					p.service.startHeartbeatLoop(ctx)
					return
				}
				break
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
			wait = min(wait*2, 5*time.Second)
		}
	}
}

func validHostPair(pem []byte, name string, now time.Time) (*tls.Certificate, error) {
	pair, err := tls.X509KeyPair(pem, pem)
	if err != nil || pair.Leaf == nil || now.Before(pair.Leaf.NotBefore) || !now.Before(pair.Leaf.NotAfter) || pair.Leaf.VerifyHostname(name) != nil {
		return nil, errors.New("invalid TLS identity or lifetime")
	}
	return &pair, nil
}

// Certificate delivery uses the same per-domain authority as the cluster
// Worker. Keep manager-projected material read-only. Cache fetched pairs only
// in the unprivileged state directory and never accept a half-written key.
func (s *Service) authorizedHostPEM(ctx context.Context, root, host string, now time.Time) ([]byte, error) {
	installed := filepath.Join(root, "certs", host+".pem")
	state := filepath.Join(filepath.Dir(s.Config.CachePath), "host-certificates")
	cache := filepath.Join(state, host+".pem")
	for _, file := range []string{installed, cache} {
		// A missing projection or an empty state directory is normal on
		// the first boot. An existing but unreadable projection is not.
		if _, err := os.Lstat(file); os.IsNotExist(err) {
			continue
		} else if err != nil {
			return nil, err
		}
		data, err := readBoundedPrivateFile(file, 1<<20)
		if err != nil {
			return nil, err
		}
		pair, err := validHostPair(data, host, now)
		if err != nil {
			if file == installed {
				return nil, err
			}
			break
		}
		if file == installed {
			return data, nil
		}
		// Refresh at the last third of the certificate lifetime. A short
		// outage can use a still-valid cached pair, never an expired one.
		renewAt := pair.Leaf.NotAfter.Add(-pair.Leaf.NotAfter.Sub(pair.Leaf.NotBefore) / 3)
		if now.Before(renewAt) {
			return data, nil
		}
		if fi, err := os.Stat(cache); err == nil && now.Sub(fi.ModTime()) < min(time.Hour, pair.Leaf.NotAfter.Sub(now)/4) {
			return data, nil
		}
		replacement, err := s.fetchHostPair(ctx, host, now, cache)
		if err != nil {
			var status statusError
			if errors.As(err, &status) && (status.StatusCode == 401 || status.StatusCode == 403 || status.StatusCode == 404) {
				return nil, err
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return data, nil
		}
		return replacement, nil
	}
	return s.fetchHostPair(ctx, host, now, cache)
}

func (s *Service) fetchHostPair(ctx context.Context, host string, now time.Time, cache string) ([]byte, error) {
	bundle, err := s.fetchSharedCaddyTLSCertificate(ctx, host)
	if err != nil {
		var status statusError
		if errors.As(err, &status) {
			return nil, statusError{StatusCode: status.StatusCode}
		}
		return nil, errors.New("shared TLS authorization unavailable")
	}
	if bundle == nil {
		return nil, statusError{StatusCode: 404}
	}
	data := []byte(strings.TrimSpace(bundle.CertificatePEM) + "\n" + strings.TrimSpace(bundle.PrivateKeyPEM) + "\n")
	if len(data) > 1<<20 {
		return nil, errors.New("oversize TLS identity")
	}
	if _, err := validHostPair(data, host, now); err != nil {
		return nil, err
	}
	dir := filepath.Dir(cache)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	if fi, err := os.Lstat(dir); err != nil || !fi.IsDir() || fi.Mode().Perm()&0077 != 0 {
		return nil, fmt.Errorf("unsafe certificate directory")
	}
	if err = lkgcache.AtomicWriteFile(cache, data, 0600); err != nil {
		return nil, err
	}
	return data, nil
}

// Platform listeners also serve the local stopped and unavailable pages.
// TLS permission never grants dispatch. A disabled custom name needs the
// exact verified owner in the current signed allowlist.
func (s *Service) hostTLSAllowed(r model.EdgeRouteBinding, idx *edgeRouteIndex) bool {
	if !s.routeAllowedForThisEdge(r) || s.routeExcluded(r) {
		return false
	}
	if r.TLSPolicy == model.EdgeRouteTLSPolicyPlatform {
		return r.Status == model.EdgeRouteStatusActive || r.Status == model.EdgeRouteStatusDisabled || r.Status == model.EdgeRouteStatusUnavailable
	}
	return s.routeCanIssueTLS(r, idx.tlsAllowlist)
}

// This is the platform identity already assigned to this machine. Its
// immutable projection belongs to the signed generation. Read it once,
// then select it only for authorized names covered by its actual SANs.
func platformIdentity(root string, now time.Time) (*tls.Certificate, []byte, error) {
	path := filepath.Join(root, "platform.pem")
	if _, err := os.Lstat(path); os.IsNotExist(err) {
		return nil, nil, nil
	}
	data, err := readBoundedPrivateFile(path, 1<<20)
	if err != nil {
		return nil, nil, err
	}
	pair, err := tls.X509KeyPair(data, data)
	if err != nil || pair.Leaf == nil || now.Before(pair.Leaf.NotBefore) || !now.Before(pair.Leaf.NotAfter) {
		return nil, nil, errors.New("invalid platform identity or lifetime")
	}
	return &pair, data, nil
}

func (s *Service) hostCertificates(ctx context.Context, root string, now time.Time) (map[string][]byte, error) {
	// A new generation must pass complete cold coverage before handoff.
	return s.selectHostCertificates(ctx, root, now, nil)
}

// A running listener can withdraw one unavailable name without exiting.
// A failed name cannot inherit another SAN, keep an expired credential,
// or trigger one control-plane request on every synchronization tick.
func (s *Service) selectHostCertificates(ctx context.Context, root string, now time.Time, pending map[string]time.Time) (map[string][]byte, error) {
	idx := s.currentRouteIndex()
	if idx == nil || !idx.validUntil.After(now) || idx.publication.Candidate {
		return nil, errors.New("expired or unselected host publication")
	}
	platform, shared, err := platformIdentity(root, now)
	if err != nil {
		return nil, err
	}
	for host, after := range pending {
		if len(idx.byHost[host]) == 0 || !now.Before(after) {
			delete(pending, host)
		}
	}
	certs := make(map[string][]byte, len(idx.byHost))
	for host, items := range idx.byHost {
		for _, item := range items {
			r := item.route
			if !s.hostTLSAllowed(r, idx) {
				continue
			}
			if len(validation.IsDNS1123Subdomain(host)) != 0 {
				return nil, errors.New("invalid TLS selection")
			}
			if r.TLSPolicy == model.EdgeRouteTLSPolicyPlatform && platform != nil && platform.Leaf.VerifyHostname(host) == nil {
				certs[host] = shared
				break
			}
			// Some platform routes point to an individually verified
			// hostname outside the shared SANs. They need their own leaf.
			if _, waiting := pending[host]; waiting {
				break
			}
			data, err := s.authorizedHostPEM(ctx, root, host, now)
			if err != nil {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				if pending == nil {
					return nil, fmt.Errorf("obtain authorized certificate for %s: %w", host, err)
				}
				pending[host] = now.Add(time.Minute)
				if s.Logger != nil {
					s.Logger.Printf("host certificate unavailable for %s: %v", host, err)
				}
				break
			}
			certs[host] = data
			break
		}
	}
	if len(certs) == 0 && pending == nil {
		return nil, errors.New("empty TLS selection")
	}
	return certs, nil
}
