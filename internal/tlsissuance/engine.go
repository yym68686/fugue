package tlsissuance

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"golang.org/x/crypto/acme"
)

// DNS proofs use the normal signed publication and gray/full observation path.
// Its configured rollout budget can be ten minutes, so an issuer must retain
// ownership and proof validity beyond that budget without weakening its gates.
const AttemptTimeout = 20 * time.Minute
const LeaseDuration = 30 * time.Minute

var ErrDeferred = errors.New("certificate issuance deferred")
var ErrLeaseLost = errors.New("certificate issuance lease lost")
var errOrderCreationUnknown = errors.New("ACME order creation outcome is unknown")

type Certificate struct {
	PEM      string
	KeyPEM   string
	SHA256   string
	NotAfter time.Time
}

type Backend interface {
	ReadPolicy(context.Context) (Policy, error)
	ReadState(context.Context, Policy, string) (State, error)
	UpdateState(context.Context, Policy, string, func(*State) error) error
	CurrentCertificate(context.Context, DomainPolicy) (Certificate, error)
	PublishCertificate(context.Context, Policy, DomainPolicy, string, Certificate) error
	PresentDNS(context.Context, Policy, DomainPolicy, string, time.Time) (func(), error)
	VerifyChallenges(context.Context, DomainPolicy, string, string) error
}

type Engine struct {
	Backend    Backend
	Owner      string
	Now        func() time.Time
	HTTPClient *http.Client
	// LegacyOrderTracking keeps the persisted state compatible with API rollback
	// while the API still owns issuance. The independent worker can resume orders.
	LegacyOrderTracking bool
	// Issue is injectable for deterministic failure/lease tests. Production uses ACME.
	Issue func(context.Context, Policy, DomainPolicy, string) (Certificate, error)
}

func (e *Engine) now() time.Time {
	if e.Now != nil {
		return e.Now().UTC()
	}
	return time.Now().UTC()
}

// Reconcile performs at most one bounded issuance per pass. Each domain has a
// durable lease and a persisted retry barrier before any CA request occurs.
func (e *Engine) Reconcile(ctx context.Context) error {
	p, err := e.Backend.ReadPolicy(ctx)
	if err != nil || !p.Enabled {
		return err
	}
	if err = p.Validate(); err != nil {
		return err
	}
	var observationErrors error
	for _, d := range p.Domains {
		if d.Mode == "external" || d.NotBefore != nil && d.NotBefore.After(e.now()) {
			continue
		}
		current, err := e.Backend.CurrentCertificate(ctx, d)
		if err != nil {
			// A removed or transferred domain must not starve unrelated renewals.
			// No CA request is made for a domain whose owner cannot be observed.
			observationErrors = errors.Join(observationErrors, fmt.Errorf("%s: %w", d.Hostname, err))
			continue
		}
		if current.NotAfter.After(e.now().Add(time.Duration(p.RenewBeforeHours) * time.Hour)) {
			continue
		}
		state, err := e.Backend.ReadState(ctx, p, d.Hostname)
		if err != nil {
			return err
		}
		if awaitingOrderRecovery(state.Order, d) {
			observationErrors = errors.Join(observationErrors, fmt.Errorf("%s: %w", d.Hostname, errOrderCreationUnknown))
			continue
		}
		if state.NextAttempt.After(e.now()) || state.LeaseUntil.After(e.now()) {
			continue
		}
		return errors.Join(observationErrors, e.issueDomain(ctx, p, d, current.SHA256))
	}
	return observationErrors
}

func (e *Engine) issueDomain(parent context.Context, p Policy, d DomainPolicy, previous string) (resultErr error) {
	ctx, cancel := context.WithTimeout(parent, AttemptTimeout)
	defer cancel()
	if e.Owner == "" {
		return errors.New("certificate issuer identity required")
	}
	now := e.now()
	err := e.Backend.UpdateState(ctx, p, d.Hostname, func(state *State) error {
		if state.NextAttempt.After(now) || state.LeaseUntil.After(now) {
			return ErrDeferred
		}
		if awaitingOrderRecovery(state.Order, d) {
			return errOrderCreationUnknown
		}
		state.Owner = e.Owner
		state.LeaseUntil = now.Add(LeaseDuration)
		state.NextAttempt = now.Add(time.Duration(p.RetryBaseSeconds) * time.Second)
		state.Token = ""
		state.KeyAuthorization = ""
		state.ChallengeExpires = time.Time{}
		return nil
	})
	if err != nil {
		return err
	}
	defer func() {
		finishCtx, done := context.WithTimeout(context.WithoutCancel(parent), 10*time.Second)
		defer done()
		persistErr := e.Backend.UpdateState(finishCtx, p, d.Hostname, func(state *State) error {
			if state.Owner != e.Owner {
				return ErrLeaseLost
			}
			state.Owner = ""
			state.LeaseUntil = time.Time{}
			state.Token = ""
			state.KeyAuthorization = ""
			state.ChallengeExpires = time.Time{}
			if resultErr == nil {
				state.Order = nil
				state.Failures = 0
				state.LastError = ""
				state.LastSuccess = e.now()
				return nil
			}
			state.Failures++
			state.LastError = FailureClass(resultErr)
			next := RetryAt(e.now(), time.Duration(p.RetryBaseSeconds)*time.Second, state.Failures, resultErr)
			if next.After(state.NextAttempt) {
				state.NextAttempt = next
			}
			return nil
		})
		if persistErr != nil {
			resultErr = errors.Join(resultErr, persistErr)
		}
	}()
	if err = e.fence(ctx, p, d); err != nil {
		return err
	}
	issue := e.Issue
	if issue == nil {
		issue = e.issueACME
	}
	cert, err := issue(ctx, p, d, previous)
	if err != nil {
		return err
	}
	if err = e.fence(ctx, p, d); err != nil {
		return err
	}
	return e.Backend.PublishCertificate(ctx, p, d, previous, cert)
}

func (e *Engine) fence(ctx context.Context, p Policy, d DomainPolicy) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	current, err := e.Backend.ReadPolicy(ctx)
	if err != nil {
		return err
	}
	if !current.Enabled || current.Generation != p.Generation || current.IssuerID != p.IssuerID || current.DirectoryURL != p.DirectoryURL {
		return ErrLeaseLost
	}
	state, err := e.Backend.ReadState(ctx, p, d.Hostname)
	if err != nil {
		return err
	}
	if state.Owner != e.Owner || !state.LeaseUntil.After(e.now().Add(time.Minute)) {
		return ErrLeaseLost
	}
	return nil
}

func RetryAt(now time.Time, base time.Duration, failures int, err error) time.Time {
	delay := base * time.Duration(1<<min(max(failures-1, 0), 4))
	if delay > 24*time.Hour {
		delay = 24 * time.Hour
	}
	next := now.Add(delay)
	var problem *acme.Error
	if errors.As(err, &problem) {
		raw := problem.Header.Get("Retry-After")
		if seconds, parseErr := strconv.ParseInt(raw, 10, 32); parseErr == nil && seconds > 0 {
			if until := now.Add(time.Duration(seconds) * time.Second); until.After(next) {
				next = until
			}
		} else if until, parseErr := http.ParseTime(raw); parseErr == nil && until.After(next) {
			next = until
		}
	}
	return next
}

func FailureClass(err error) string {
	if errors.Is(err, errOrderCreationUnknown) {
		return "ca_order_creation_unknown"
	}
	var problem *acme.Error
	if errors.As(err, &problem) {
		if problem.StatusCode == 429 {
			return "ca_rate_limited"
		}
		return "ca_request_failed"
	}
	if errors.Is(err, ErrLeaseLost) {
		return "issuance_authority_changed"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "issuance_timeout"
	}
	return "issuance_or_validation_failed"
}

func (e *Engine) account(ctx context.Context, p Policy) (*acme.Client, error) {
	keyState, err := e.Backend.ReadState(ctx, p, "account")
	if err != nil {
		return nil, err
	}
	if keyState.NextAttempt.After(e.now()) {
		return nil, ErrDeferred
	}
	if keyState.AccountKeyPEM == "" {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			return nil, err
		}
		der, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			return nil, err
		}
		raw := string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
		err = e.Backend.UpdateState(ctx, p, "account", func(state *State) error {
			if state.AccountKeyPEM == "" {
				state.AccountKeyPEM = raw
			}
			keyState = *state
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	client, err := e.accountClient(p, keyState)
	if err != nil {
		return nil, err
	}
	if client.KID == "" {
		var contacts []string
		if p.Contact != "" {
			contacts = []string{p.Contact}
		}
		account, err := client.Register(ctx, &acme.Account{Contact: contacts}, acme.AcceptTOS)
		if errors.Is(err, acme.ErrAccountAlreadyExists) && client.KID != "" {
			// Register found the same persisted account key after an earlier
			// registration response was lost. The ACME client keeps its URL.
			err = nil
		} else if err == nil {
			client.KID = acme.KeyID(account.URI)
		}
		if err == nil && client.KID == "" {
			err = errors.New("ACME authority returned no account URL")
		}
		if err != nil {
			persistCtx, done := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer done()
			persistErr := e.Backend.UpdateState(persistCtx, p, "account", func(state *State) error {
				state.Failures++
				state.LastError = FailureClass(err)
				if next := RetryAt(e.now(), time.Duration(p.RetryBaseSeconds)*time.Second, state.Failures, err); next.After(state.NextAttempt) {
					state.NextAttempt = next
				}
				return nil
			})
			if persistErr != nil {
				return nil, errors.Join(err, persistErr)
			}
			return nil, err
		}
		if err = e.Backend.UpdateState(ctx, p, "account", func(state *State) error {
			state.AccountURI = string(client.KID)
			state.Failures = 0
			state.LastError = ""
			state.NextAttempt = time.Time{}
			return nil
		}); err != nil {
			return nil, err
		}
	}
	return client, nil
}

func (e *Engine) accountClient(p Policy, state State) (*acme.Client, error) {
	block, _ := pem.Decode([]byte(state.AccountKeyPEM))
	if block == nil {
		return nil, errors.New("stored ACME account key is invalid")
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, err
	}
	key, ok := parsed.(*ecdsa.PrivateKey)
	if !ok {
		return nil, errors.New("unsupported stored ACME account key")
	}
	return &acme.Client{Key: key, DirectoryURL: p.DirectoryURL, HTTPClient: e.HTTPClient,
		UserAgent: "Fugue centralized certificate issuer", KID: acme.KeyID(state.AccountURI),
		RetryBackoff: func(int, *http.Request, *http.Response) time.Duration { return 0 }}, nil
}

// RecoverOrder binds an explicitly identified CA order to an existing hold.
// The authority lookup uses the persisted account and performs no CA write.
func (e *Engine) RecoverOrder(ctx context.Context, host, orderURI string) error {
	p, err := e.Backend.ReadPolicy(ctx)
	if err != nil {
		return err
	}
	domain, found := p.Domain(host)
	if !p.Enabled || !found || domain.Mode == "external" || p.Validate() != nil {
		return ErrDeferred
	}
	if !sameAuthorityURL(p.DirectoryURL, orderURI) {
		return errors.New("recovery order must use the configured HTTPS authority")
	}
	state, err := e.Backend.ReadState(ctx, p, host)
	if err != nil {
		return err
	}
	if !awaitingOrderRecovery(state.Order, domain) || state.LeaseUntil.After(e.now()) {
		return ErrDeferred
	}
	account, err := e.Backend.ReadState(ctx, p, "account")
	if err != nil {
		return err
	}
	if account.AccountURI == "" || !sameAuthorityURL(p.DirectoryURL, account.AccountURI) {
		return errors.New("recovery requires the existing ACME account")
	}
	client, err := e.accountClient(p, account)
	if err != nil {
		return err
	}
	order, err := client.GetOrder(ctx, orderURI)
	if err != nil {
		return err
	}
	if order.URI == "" {
		order.URI = orderURI
	}
	if order.URI != orderURI || validateOrderIdentity(order, domain) != nil ||
		(order.Status != acme.StatusPending && order.Status != acme.StatusReady) ||
		(!order.Expires.IsZero() && !order.Expires.After(e.now())) {
		return errors.New("recovery order does not establish a resumable issuance")
	}
	current, err := e.Backend.ReadPolicy(ctx)
	if err != nil {
		return err
	}
	if current.Generation != p.Generation {
		return ErrLeaseLost
	}
	return e.Backend.UpdateState(ctx, p, host, func(saved *State) error {
		if saved.Order == nil || *saved.Order != *state.Order || saved.LeaseUntil.After(e.now()) {
			return ErrLeaseLost
		}
		saved.Order.URI = order.URI
		saved.Order.ExpiresAt = order.Expires
		saved.Order.CreationPending = false
		saved.LastError = ""
		saved.NextAttempt = time.Time{}
		return nil
	})
}

func sameAuthorityURL(directory, order string) bool {
	base, err := url.Parse(directory)
	if err != nil {
		return false
	}
	target, err := url.Parse(order)
	return err == nil && target.Scheme == "https" && target.User == nil && target.Fragment == "" &&
		strings.EqualFold(target.Host, base.Host) && target.Path != ""
}

func (e *Engine) issueACME(ctx context.Context, p Policy, d DomainPolicy, _ string) (Certificate, error) {
	client, err := e.account(ctx, p)
	if err != nil {
		return Certificate{}, err
	}
	if err = e.fence(ctx, p, d); err != nil {
		return Certificate{}, err
	}
	order, progress, err := e.openOrder(ctx, client, p, d)
	if err != nil {
		return Certificate{}, err
	}
	if order.Status == acme.StatusProcessing || order.Status == acme.StatusValid {
		return e.readFinalizedOrder(ctx, client, p, d, order, progress)
	}
	if order.Status != acme.StatusPending && order.Status != acme.StatusReady {
		return Certificate{}, errors.New("unexpected ACME order state")
	}
	for _, authorizationURL := range order.AuthzURLs {
		auth, err := client.GetAuthorization(ctx, authorizationURL)
		if err != nil {
			return Certificate{}, err
		}
		if auth.Identifier.Value != d.Hostname {
			return Certificate{}, errors.New("CA authorization identity differs")
		}
		if auth.Status == acme.StatusValid {
			continue
		}
		var challenge *acme.Challenge
		for _, candidate := range auth.Challenges {
			if candidate.Type == d.Mode {
				challenge = candidate
				break
			}
		}
		if challenge == nil || !ValidToken(challenge.Token) {
			return Certificate{}, errors.New("CA did not offer configured challenge")
		}
		value, err := client.HTTP01ChallengeResponse(challenge.Token)
		if d.Mode == "dns-01" {
			value, err = client.DNS01ChallengeRecord(challenge.Token)
		}
		if err != nil {
			return Certificate{}, err
		}
		expires := e.now().Add(AttemptTimeout)
		if d.Mode == "http-01" {
			err = e.Backend.UpdateState(ctx, p, d.Hostname, func(state *State) error {
				if state.Owner != e.Owner {
					return ErrLeaseLost
				}
				state.Token = challenge.Token
				state.KeyAuthorization = value
				state.ChallengeExpires = expires
				return nil
			})
		} else {
			var cleanup func()
			cleanup, err = e.Backend.PresentDNS(ctx, p, d, value, expires)
			if cleanup != nil {
				defer cleanup()
			}
		}
		if err != nil {
			return Certificate{}, err
		}
		if err = e.Backend.VerifyChallenges(ctx, d, challenge.Token, value); err != nil {
			return Certificate{}, err
		}
		if err = e.fence(ctx, p, d); err != nil {
			return Certificate{}, err
		}
		if _, err = client.Accept(ctx, challenge); err != nil {
			return Certificate{}, err
		}
		if _, err = client.WaitAuthorization(ctx, authorizationURL); err != nil {
			return Certificate{}, err
		}
	}
	ready, err := client.WaitOrder(ctx, order.URI)
	if err != nil {
		return Certificate{}, err
	}
	if ready.Status == acme.StatusValid {
		return e.readFinalizedOrder(ctx, client, p, d, ready, progress)
	}
	if err = e.fence(ctx, p, d); err != nil {
		return Certificate{}, err
	}
	key, err := e.orderKey(ctx, p, d, progress)
	if err != nil {
		return Certificate{}, err
	}
	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{DNSNames: []string{d.Hostname}}, key)
	if err != nil {
		return Certificate{}, err
	}
	chain, _, err := client.CreateOrderCert(ctx, order.FinalizeURL, csr, true)
	if err != nil {
		return Certificate{}, err
	}
	return orderCertificate(chain, progress.CertificateKey)
}

func (e *Engine) openOrder(ctx context.Context, client *acme.Client, p Policy, d DomainPolicy) (*acme.Order, *OrderProgress, error) {
	state, err := e.Backend.ReadState(ctx, p, d.Hostname)
	if err != nil {
		return nil, nil, err
	}
	progress := state.Order
	if awaitingOrderRecovery(progress, d) {
		return nil, nil, errOrderCreationUnknown
	}
	// The state key already binds the CA directory, account and hostname.
	// Policy generation fences effects, but an edit must not discard an order
	// and private key that are still owned by the same app and tenant.
	if progress != nil && progress.AppID == d.AppID && progress.TenantID == d.TenantID {
		if progress.URI == "" {
			return nil, nil, errors.New("stored ACME order URI is missing")
		}
		order, err := client.GetOrder(ctx, progress.URI)
		if err == nil {
			// A read can omit Location. The persisted URI already identifies
			// the order created by this account for this domain.
			if order.URI == "" {
				order.URI = progress.URI
			} else if order.URI != progress.URI {
				return nil, nil, errors.New("ACME order URI changed")
			}
			if err := validateOrderIdentity(order, d); err != nil {
				return nil, nil, err
			}
			if order.Status != acme.StatusInvalid && (progress.ExpiresAt.IsZero() || progress.ExpiresAt.After(e.now()) ||
				order.Status == acme.StatusValid || order.Status == acme.StatusProcessing) {
				return order, progress, nil
			}
		}
		if err != nil {
			var problem *acme.Error
			if !errors.As(err, &problem) || (problem.StatusCode != http.StatusNotFound && problem.StatusCode != http.StatusGone) {
				return nil, nil, err
			}
		}
	}
	if _, err := client.Discover(ctx); err != nil {
		return nil, nil, err
	}
	if err := e.fence(ctx, p, d); err != nil {
		return nil, nil, err
	}
	if e.LegacyOrderTracking {
		order, err := client.AuthorizeOrder(ctx, acme.DomainIDs(d.Hostname))
		if err != nil {
			return nil, nil, err
		}
		if err := validateOrderIdentity(order, d); err != nil {
			return nil, nil, err
		}
		return order, &OrderProgress{URI: order.URI, ExpiresAt: order.Expires}, nil
	}
	progress = &OrderProgress{CreationPending: true, Generation: p.Generation, IssuerID: p.IssuerID, TenantID: d.TenantID, AppID: d.AppID}
	if err := e.updateOrder(ctx, p, d, progress); err != nil {
		return nil, nil, err
	}
	order, err := client.AuthorizeOrder(ctx, acme.DomainIDs(d.Hostname))
	if err != nil {
		var problem *acme.Error
		if errors.As(err, &problem) && problem.StatusCode >= 400 && problem.StatusCode < 500 &&
			strings.HasPrefix(problem.ProblemType, "urn:ietf:params:acme:error:") {
			if clearErr := e.updateOrder(ctx, p, d, nil); clearErr == nil {
				return nil, nil, err
			} else {
				err = errors.Join(err, clearErr)
			}
		}
		return nil, nil, errors.Join(errOrderCreationUnknown, err)
	}
	if err := validateOrderIdentity(order, d); err != nil {
		return nil, nil, errors.Join(errOrderCreationUnknown, err)
	}
	progress.URI = order.URI
	progress.ExpiresAt = order.Expires
	progress.CreationPending = false
	if err := e.updateOrder(ctx, p, d, progress); err != nil {
		return nil, nil, errors.Join(errOrderCreationUnknown, err)
	}
	return order, progress, nil
}

func awaitingOrderRecovery(progress *OrderProgress, domain DomainPolicy) bool {
	return progress != nil && progress.CreationPending && progress.AppID == domain.AppID && progress.TenantID == domain.TenantID
}

func validateOrderIdentity(order *acme.Order, d DomainPolicy) error {
	if order.URI == "" || len(order.Identifiers) != 1 || order.Identifiers[0].Type != "dns" || order.Identifiers[0].Value != d.Hostname {
		return errors.New("ACME order identity differs")
	}
	return nil
}

func (e *Engine) updateOrder(ctx context.Context, p Policy, d DomainPolicy, progress *OrderProgress) error {
	return e.Backend.UpdateState(ctx, p, d.Hostname, func(state *State) error {
		if state.Owner != e.Owner || !state.LeaseUntil.After(e.now().Add(time.Minute)) {
			return ErrLeaseLost
		}
		state.Order = nil
		if progress != nil {
			copy := *progress
			state.Order = &copy
		}
		return nil
	})
}

func (e *Engine) orderKey(ctx context.Context, p Policy, d DomainPolicy, progress *OrderProgress) (*ecdsa.PrivateKey, error) {
	if progress.CertificateKey != "" {
		block, _ := pem.Decode([]byte(progress.CertificateKey))
		if block == nil {
			return nil, errors.New("stored ACME certificate key is invalid")
		}
		parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		if err != nil {
			return nil, err
		}
		key, ok := parsed.(*ecdsa.PrivateKey)
		if !ok {
			return nil, errors.New("unsupported stored ACME certificate key")
		}
		return key, nil
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, err
	}
	progress.CertificateKey = string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
	if !e.LegacyOrderTracking {
		if err := e.updateOrder(ctx, p, d, progress); err != nil {
			return nil, err
		}
	}
	return key, nil
}

func (e *Engine) readFinalizedOrder(ctx context.Context, client *acme.Client, p Policy, d DomainPolicy, order *acme.Order, progress *OrderProgress) (Certificate, error) {
	if progress.CertificateKey == "" {
		return Certificate{}, errors.New("ACME finalized order has no durable certificate key")
	}
	if order.Status == acme.StatusProcessing {
		current, err := client.WaitOrder(ctx, order.URI)
		if err != nil {
			return Certificate{}, err
		}
		order = current
	}
	if order.Status != acme.StatusValid || order.CertURL == "" {
		return Certificate{}, errors.New("ACME finalized certificate is unavailable")
	}
	if order.URI == "" {
		order.URI = progress.URI
	} else if order.URI != progress.URI {
		return Certificate{}, errors.New("ACME order URI changed")
	}
	if err := validateOrderIdentity(order, d); err != nil {
		return Certificate{}, err
	}
	if err := e.fence(ctx, p, d); err != nil {
		return Certificate{}, err
	}
	chain, err := client.FetchCert(ctx, order.CertURL, true)
	if err != nil {
		return Certificate{}, err
	}
	return orderCertificate(chain, progress.CertificateKey)
}

func orderCertificate(chain [][]byte, keyPEM string) (Certificate, error) {
	if len(chain) == 0 {
		return Certificate{}, errors.New("CA returned empty certificate chain")
	}
	leaf, err := x509.ParseCertificate(chain[0])
	if err != nil {
		return Certificate{}, err
	}
	cert := Certificate{KeyPEM: keyPEM, SHA256: fmt.Sprintf("%x", sha256.Sum256(leaf.Raw)), NotAfter: leaf.NotAfter}
	for _, der := range chain {
		cert.PEM += string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	}
	return cert, nil
}
