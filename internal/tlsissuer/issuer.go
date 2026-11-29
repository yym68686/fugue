// Package tlsissuer binds the certificate issuance engine to durable TLS, app, and DNS records.
package tlsissuer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/tlscertificate"
	"fugue/internal/tlsissuance"

	"github.com/miekg/dns"
)

type Store interface {
	ReadTLSIssuancePolicy(context.Context) (tlsissuance.Policy, error)
	ReadTLSIssuanceWriter(context.Context) (store.TLSIssuanceWriter, error)
	ReadTLSIssuanceState(context.Context, string, string, string) (tlsissuance.State, error)
	UpdateTLSIssuanceStateForWriter(context.Context, store.TLSIssuanceWriter, string, string, string, func(*tlsissuance.State) error) error
	ReadTLSIssuanceCertificate(context.Context, tlsissuance.DomainPolicy) (model.EdgeTLSCertificate, error)
	ReadTLSIssuanceProject(context.Context, tlsissuance.DomainPolicy) (string, error)
	PublishIssuedAppDomainCertificate(context.Context, model.EdgeTLSCertificate, string, string, store.TLSIssuanceEffect) (model.EdgeTLSCertificate, error)
	PresentIssuerDNSChallenge(context.Context, model.DNSACMEChallenge, store.TLSIssuanceEffect) (model.DNSACMEChallenge, error)
	RemoveIssuerDNSChallenge(context.Context, model.DNSACMEChallenge, store.TLSIssuanceEffect) (model.DNSACMEChallenge, error)
}

type backend struct {
	store  Store
	writer store.TLSIssuanceWriter
	owner  string
}

func (b backend) effect(p tlsissuance.Policy, d tlsissuance.DomainPolicy) store.TLSIssuanceEffect {
	return store.TLSIssuanceEffect{Writer: b.writer, Attempt: b.owner, Policy: p, Domain: d}
}

func (b backend) ReadPolicy(ctx context.Context) (tlsissuance.Policy, error) {
	return b.store.ReadTLSIssuancePolicy(ctx)
}
func (b backend) ReadState(ctx context.Context, p tlsissuance.Policy, host string) (tlsissuance.State, error) {
	return b.store.ReadTLSIssuanceState(ctx, p.IssuerID, p.DirectoryURL, host)
}
func (b backend) UpdateState(ctx context.Context, p tlsissuance.Policy, host string, fn func(*tlsissuance.State) error) error {
	return b.store.UpdateTLSIssuanceStateForWriter(ctx, b.writer, p.IssuerID, p.DirectoryURL, host, fn)
}

func (b backend) CurrentCertificate(ctx context.Context, d tlsissuance.DomainPolicy) (tlsissuance.Certificate, error) {
	c, err := b.store.ReadTLSIssuanceCertificate(ctx, d)
	if err != nil {
		return tlsissuance.Certificate{}, err
	}
	if c.Hostname == "" {
		return tlsissuance.Certificate{}, nil
	}
	if c.AppID != d.AppID || c.TenantID != d.TenantID {
		return tlsissuance.Certificate{}, errors.New("shared certificate belongs to different owner")
	}
	result := tlsissuance.Certificate{SHA256: c.CertificateSHA256}
	if leaf, validateErr := tlscertificate.ValidatePublic(d.Hostname, c.CertificatePEM, c.PrivateKeyPEM, time.Now(), nil); validateErr == nil {
		result.NotAfter = leaf.NotAfter
	}
	return result, nil
}

func (b backend) PublishCertificate(ctx context.Context, p tlsissuance.Policy, d tlsissuance.DomainPolicy, previous string, c tlsissuance.Certificate) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	leaf, err := tlscertificate.ValidatePublic(d.Hostname, c.PEM, c.KeyPEM, time.Now(), nil)
	if err != nil {
		return err
	}
	project, err := b.store.ReadTLSIssuanceProject(ctx, d)
	if err != nil {
		return err
	}
	_, err = b.store.PublishIssuedAppDomainCertificate(ctx, model.EdgeTLSCertificate{Hostname: d.Hostname, AppID: d.AppID, TenantID: d.TenantID,
		CertificatePEM: c.PEM, PrivateKeyPEM: c.KeyPEM, CertificateSHA256: c.SHA256, NotAfter: &leaf.NotAfter, IssuerStorage: "fugue-central-acme", MetadataJSON: "{}"}, project, previous, b.effect(p, d))
	return err
}

func (b backend) PresentDNS(ctx context.Context, p tlsissuance.Policy, d tlsissuance.DomainPolicy, value string, expires time.Time) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	effect := b.effect(p, d)
	challenge, err := b.store.PresentIssuerDNSChallenge(ctx, model.DNSACMEChallenge{Zone: d.DNSZone, Name: "_acme-challenge." + d.Hostname, Value: value, TTL: 30, ExpiresAt: expires, Owner: p.IssuerID, CreatedBy: "tls-issuer"}, effect)
	if err != nil {
		return nil, err
	}
	return func() { _, _ = b.store.RemoveIssuerDNSChallenge(context.WithoutCancel(ctx), challenge, effect) }, nil
}

func (b backend) VerifyChallenges(ctx context.Context, d tlsissuance.DomainPolicy, token, value string) error {
	propagationTimeout := 2 * time.Minute
	if d.Mode == "dns-01" {
		// Include capture plus the producer's bounded gray/full rollout. A
		// successful write is not evidence that either authority serves it.
		propagationTimeout = 12 * time.Minute
	}
	deadline, done := context.WithTimeout(ctx, propagationTimeout)
	defer done()
	targets := append([]string(nil), d.ValidationTargets...)
	if d.Mode == "http-01" {
		// Include every currently advertised A/AAAA entry, including CDN
		// addresses, as well as the explicitly declared direct edge entries.
		addresses, err := net.DefaultResolver.LookupIPAddr(deadline, d.Hostname)
		if err != nil || len(addresses) == 0 {
			return errors.New("public HTTP challenge entries not observed")
		}
		seen := map[string]bool{}
		for _, target := range targets {
			seen[target] = true
		}
		for _, address := range addresses {
			ip := address.IP
			if !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.IsLoopback() || ip.IsLinkLocalUnicast() {
				return errors.New("HTTP challenge resolves to nonpublic address")
			}
			if !seen[ip.String()] {
				targets = append(targets, ip.String())
				seen[ip.String()] = true
			}
		}
		if len(targets) > 64 {
			return errors.New("too many public challenge entries")
		}
	}
	for {
		all := true
		for _, target := range targets {
			if err := verifyChallengeTarget(deadline, d, target, token, value); err != nil {
				all = false
				break
			}
		}
		if all {
			return nil
		}
		timer := time.NewTimer(3 * time.Second)
		select {
		case <-deadline.Done():
			timer.Stop()
			return fmt.Errorf("challenge did not propagate to every declared entry: %w", deadline.Err())
		case <-timer.C:
		}
	}
}

func verifyChallengeTarget(ctx context.Context, d tlsissuance.DomainPolicy, target, token, value string) error {
	if d.Mode == "http-01" {
		transport := &http.Transport{Proxy: nil, DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(address)
			if err != nil || host != d.Hostname || (port != "80" && port != "443") {
				return nil, errors.New("challenge redirect destination differs")
			}
			return (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, "tcp", net.JoinHostPort(target, port))
		}}
		defer transport.CloseIdleConnections()
		client := &http.Client{Transport: transport, Timeout: 5 * time.Second, CheckRedirect: func(next *http.Request, previous []*http.Request) error {
			if len(previous) > 2 || next.URL.Scheme != "https" || next.URL.Hostname() != d.Hostname || next.URL.User != nil || next.URL.Port() != "" && next.URL.Port() != "443" || next.URL.Path != "/.well-known/acme-challenge/"+token {
				return http.ErrUseLastResponse
			}
			return nil
		}}
		r, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+d.Hostname+"/.well-known/acme-challenge/"+token, nil)
		if err != nil {
			return err
		}
		response, err := client.Do(r)
		if err != nil {
			return err
		}
		defer response.Body.Close()
		body, err := io.ReadAll(io.LimitReader(response.Body, 4096))
		if err != nil {
			return err
		}
		if response.StatusCode != 200 || strings.TrimSpace(string(body)) != value {
			return errors.New("HTTP challenge proof differs")
		}
		return nil
	}
	for _, protocol := range []string{"udp", "tcp"} {
		message := new(dns.Msg)
		message.SetQuestion(dns.Fqdn("_acme-challenge."+d.Hostname), dns.TypeTXT)
		message.RecursionDesired = false
		answer, _, err := (&dns.Client{Net: protocol, Timeout: 3 * time.Second}).ExchangeContext(ctx, message, target)
		if err != nil {
			return err
		}
		found := false
		if answer != nil && answer.Rcode == dns.RcodeSuccess && answer.Authoritative && !answer.Truncated {
			for _, record := range answer.Answer {
				if txt, ok := record.(*dns.TXT); ok && strings.EqualFold(txt.Hdr.Name, message.Question[0].Name) && strings.Join(txt.Txt, "") == value {
					found = true
				}
			}
		}
		if !found {
			return errors.New("authoritative DNS challenge proof differs")
		}
	}
	return nil
}

func Run(ctx context.Context, db Store, writer store.TLSIssuanceWriter, logf func(string, ...any)) {
	run(ctx, db, writer, logf, nil, nil)
}

// RunWorker reports entry into an active pass separately from completion. DNS
// propagation can take longer than the ownership handoff observation window.
func RunWorker(ctx context.Context, db *PostgresWorker, logf func(string, ...any), entered, completed func()) {
	run(ctx, db, store.TLSIssuanceWorkerWriter, logf, entered, completed)
}

func RecoverWorkerOrder(ctx context.Context, db *PostgresWorker, host, uri string) error {
	return newEngine(db, store.TLSIssuanceWorkerWriter).RecoverOrder(ctx, host, uri)
}

func newEngine(db Store, writer store.TLSIssuanceWriter) *tlsissuance.Engine {
	owner := model.NewID("issuer")
	return &tlsissuance.Engine{Backend: backend{store: db, writer: writer, owner: owner}, Owner: owner,
		LegacyOrderTracking: writer == store.TLSIssuanceAPIWriter,
		HTTPClient:          &http.Client{Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}

func run(ctx context.Context, db Store, writer store.TLSIssuanceWriter, logf func(string, ...any), entered, completed func()) {
	engine := newEngine(db, writer)
	for {
		probe, cancel := context.WithTimeout(ctx, 3*time.Second)
		owner, err := db.ReadTLSIssuanceWriter(probe)
		if err == nil && completed != nil {
			_, err = db.ReadTLSIssuancePolicy(probe)
		}
		cancel()
		if err == nil && owner == writer {
			if entered != nil {
				entered()
			}
			err = engine.Reconcile(ctx)
		}
		if err == nil && completed != nil {
			completed()
		}
		if err != nil && !errors.Is(err, tlsissuance.ErrDeferred) && !errors.Is(err, store.ErrConflict) && ctx.Err() == nil && logf != nil {
			logf("certificate issuance pass failed class=%s", tlsissuance.FailureClass(err))
		}
		timer := time.NewTimer(time.Minute)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}
