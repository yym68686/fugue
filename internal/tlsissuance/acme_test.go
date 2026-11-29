package tlsissuance

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type failFirstCertificatePublish struct {
	*testBackend
	failed bool
}

func (b *failFirstCertificatePublish) PublishCertificate(ctx context.Context, p Policy, d DomainPolicy, previous string, c Certificate) error {
	if !b.failed {
		b.failed = true
		return errors.New("lost database connection after CA finalized order")
	}
	return b.testBackend.PublishCertificate(ctx, p, d, previous, c)
}

func TestACMEProtocolUsesSharedProofAndPublishesMatchingCertificate(t *testing.T) {
	b := fixtureBackend()
	var mu sync.Mutex
	validated, finalized := false, false
	orders, finalizations := 0, 0
	var issued []byte
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	rootTemplate := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Fixture CA"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(365 * 24 * time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	rootDER, err := x509.CreateCertificate(rand.Reader, rootTemplate, rootTemplate, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	root, _ := x509.ParseCertificate(rootDER)
	var authority *httptest.Server
	token := strings.Repeat("a", 32)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Replay-Nonce", base64.RawURLEncoding.EncodeToString([]byte(time.Now().String())))
		w.Header().Set("Content-Type", "application/json")
		base := authority.URL
		order := func(status string) map[string]any {
			return map[string]any{"status": status, "identifiers": []map[string]string{{"type": "dns", "value": "site.example.test"}},
				"authorizations": []string{base + "/authorization"}, "finalize": base + "/finalize", "certificate": base + "/certificate"}
		}
		switch r.URL.Path {
		case "/directory":
			json.NewEncoder(w).Encode(map[string]string{"newNonce": base + "/nonce", "newAccount": base + "/account", "newOrder": base + "/orders"})
		case "/nonce":
			w.WriteHeader(200)
		case "/account":
			w.Header().Set("Location", base+"/account/1")
			w.WriteHeader(201)
			io.WriteString(w, `{"status":"valid"}`)
		case "/orders":
			orders++
			w.Header().Set("Location", base+"/order/1")
			w.WriteHeader(201)
			json.NewEncoder(w).Encode(order("pending"))
		case "/authorization":
			status := "pending"
			if validated {
				status = "valid"
			}
			json.NewEncoder(w).Encode(map[string]any{"status": status, "identifier": map[string]string{"type": "dns", "value": "site.example.test"}, "challenges": []any{map[string]string{"type": "http-01", "status": status, "url": base + "/challenge", "token": token}}})
		case "/challenge":
			b.mu.Lock()
			state := b.states["site.example.test"]
			b.mu.Unlock()
			if state.Token != token || !strings.HasPrefix(state.KeyAuthorization, token+".") || !state.ChallengeExpires.After(time.Now()) {
				t.Error("CA accepted before shared proof publication")
			}
			validated = true
			json.NewEncoder(w).Encode(map[string]string{"type": "http-01", "status": "valid", "url": base + "/challenge", "token": token})
		case "/order/1":
			status := "pending"
			if validated {
				status = "ready"
			}
			if finalized {
				status = "valid"
			}
			json.NewEncoder(w).Encode(order(status))
		case "/finalize":
			finalizations++
			var jws struct {
				Payload string `json:"payload"`
			}
			if err := json.NewDecoder(r.Body).Decode(&jws); err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			payload, err := base64.RawURLEncoding.DecodeString(jws.Payload)
			if err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			var finalize struct {
				CSR string `json:"csr"`
			}
			json.Unmarshal(payload, &finalize)
			der, err := base64.RawURLEncoding.DecodeString(finalize.CSR)
			if err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			csr, err := x509.ParseCertificateRequest(der)
			if err != nil || csr.CheckSignature() != nil || len(csr.DNSNames) != 1 || csr.DNSNames[0] != "site.example.test" {
				t.Error("CSR identity or signature differs")
				w.WriteHeader(400)
				return
			}
			leaf := &x509.Certificate{SerialNumber: big.NewInt(2), DNSNames: csr.DNSNames, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(90 * 24 * time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
			certDER, err := x509.CreateCertificate(rand.Reader, leaf, root, csr.PublicKey, key)
			if err != nil {
				t.Error(err)
				w.WriteHeader(500)
				return
			}
			issued = append(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER}), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: rootDER})...)
			finalized = true
			json.NewEncoder(w).Encode(order("valid"))
		case "/certificate":
			w.Header().Set("Content-Type", "application/pem-certificate-chain")
			w.Write(issued)
		default:
			t.Errorf("unexpected ACME request %s", r.URL.Path)
			http.NotFound(w, r)
		}
	})
	authority = httptest.NewTLSServer(handler)
	defer authority.Close()
	b.p.DirectoryURL = authority.URL + "/directory"
	publisher := &failFirstCertificatePublish{testBackend: b}
	engine := &Engine{Backend: publisher, Owner: "issuer", HTTPClient: authority.Client()}
	if err := engine.Reconcile(t.Context()); err == nil || !publisher.failed || b.publishes != 0 || b.cert.SHA256 != "old-valid" {
		t.Fatalf("did not preserve the existing certificate on a lost publication: %v", err)
	}
	saved := b.states["site.example.test"]
	if saved.Order == nil || saved.Order.URI == "" || saved.Order.CertificateKey == "" {
		t.Fatal("CA order and certificate key were missing after the failed publication")
	}
	b.p.Generation++
	replacement := &Engine{Backend: publisher, Owner: "replacement", HTTPClient: authority.Client(),
		Now: func() time.Time { return saved.NextAttempt.Add(time.Second) }}
	if err := replacement.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if orders != 1 || finalizations != 1 || !validated || !finalized || b.publishes != 1 || b.cert.SHA256 == "old-valid" || b.cert.KeyPEM != saved.Order.CertificateKey {
		t.Fatal("ACME order was not resumed", orders, finalizations, validated, finalized, b.publishes)
	}
	block, _ := pem.Decode([]byte(b.cert.PEM))
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil || leaf.VerifyHostname("site.example.test") != nil {
		t.Fatal("published wrong certificate", err)
	}
	if state := b.states["site.example.test"]; state.Token != "" || state.Order != nil {
		t.Fatal("finished proof or order remained active")
	}
}

func TestACMEOrderCreationWithLostResultIsNotRetriedByReplacement(t *testing.T) {
	b := fixtureBackend()
	var requests, lookups atomic.Int32
	var authority *httptest.Server
	authority = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Replay-Nonce", base64.RawURLEncoding.EncodeToString([]byte(time.Now().String())))
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/directory":
			json.NewEncoder(w).Encode(map[string]string{"newNonce": authority.URL + "/nonce",
				"newAccount": authority.URL + "/account", "newOrder": authority.URL + "/orders"})
		case "/nonce":
			w.WriteHeader(http.StatusOK)
		case "/account":
			w.Header().Set("Location", authority.URL+"/account/1")
			w.WriteHeader(http.StatusCreated)
			io.WriteString(w, `{"status":"valid"}`)
		case "/orders":
			requests.Add(1)
			state, _ := b.ReadState(r.Context(), b.p, "site.example.test")
			if state.Order == nil || !state.Order.CreationPending {
				t.Error("order creation reached the CA before the recovery state persisted")
			}
			w.WriteHeader(http.StatusBadGateway)
		case "/order/mismatched", "/order/recovered":
			lookups.Add(1)
			var jws struct{ Payload, Protected string }
			if err := json.NewDecoder(r.Body).Decode(&jws); err != nil || jws.Payload != "" {
				t.Error("recovery must use authenticated POST-as-GET")
			}
			var header struct{ KID string }
			protected, err := base64.RawURLEncoding.DecodeString(jws.Protected)
			if err != nil || json.Unmarshal(protected, &header) != nil || header.KID != authority.URL+"/account/1" {
				t.Error("recovery did not use the original account")
			}
			name := "site.example.test"
			if r.URL.Path == "/order/mismatched" {
				name = "foreign.example.test"
			}
			json.NewEncoder(w).Encode(map[string]any{"status": "pending", "expires": time.Now().Add(7 * 24 * time.Hour),
				"identifiers": []map[string]string{{"type": "dns", "value": name}}})
		default:
			t.Errorf("unexpected ACME request %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer authority.Close()
	b.p.DirectoryURL = authority.URL + "/directory"
	issuer := &Engine{Backend: b, Owner: "issuer", HTTPClient: authority.Client()}
	if err := issuer.Reconcile(t.Context()); !errors.Is(err, errOrderCreationUnknown) {
		t.Fatalf("first attempt did not report an ambiguous order creation: %v", err)
	}
	state := b.states["site.example.test"]
	if state.Order == nil || !state.Order.CreationPending || state.LastError != "ca_order_creation_unknown" {
		t.Fatalf("ambiguous creation was not durable: %#v", state)
	}
	// A routine policy generation increase must not release the recovery hold.
	b.p.Generation++
	replacement := &Engine{Backend: b, Owner: "replacement", HTTPClient: authority.Client(),
		Now: func() time.Time { return state.NextAttempt.Add(time.Second) }}
	if err := replacement.Reconcile(t.Context()); !errors.Is(err, errOrderCreationUnknown) {
		t.Fatalf("replacement did not retain the recovery hold: %v", err)
	}
	if requests.Load() != 1 || b.publishes != 0 {
		t.Fatalf("requests = %d, certificate publications = %d", requests.Load(), b.publishes)
	}
	if err := replacement.RecoverOrder(t.Context(), "site.example.test", "https://other.example.test/order/recovered"); err == nil || lookups.Load() != 0 {
		t.Fatalf("foreign authority allowed: %v", err)
	}
	if err := replacement.RecoverOrder(t.Context(), "site.example.test", authority.URL+"/order/mismatched"); err == nil {
		t.Fatal("foreign hostname cleared the hold")
	}
	orderURL := authority.URL + "/order/recovered"
	if err := replacement.RecoverOrder(t.Context(), "site.example.test", orderURL); err != nil {
		t.Fatal(err)
	}
	state = b.states["site.example.test"]
	if state.Order == nil || state.Order.CreationPending || state.Order.URI != orderURL || !state.NextAttempt.IsZero() || requests.Load() != 1 || lookups.Load() != 2 || b.publishes != 0 {
		t.Fatalf("verified recovery changed the wrong state: %+v", state.Order)
	}
}

func TestACMELegacyWriterLeavesOrderStateReadableByRollback(t *testing.T) {
	b := fixtureBackend()
	var authority *httptest.Server
	authority = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Replay-Nonce", base64.RawURLEncoding.EncodeToString([]byte(time.Now().String())))
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/directory":
			json.NewEncoder(w).Encode(map[string]string{"newNonce": authority.URL + "/nonce",
				"newAccount": authority.URL + "/account", "newOrder": authority.URL + "/orders"})
		case "/nonce":
			w.WriteHeader(http.StatusOK)
		case "/account":
			w.Header().Set("Location", authority.URL+"/account/1")
			w.WriteHeader(http.StatusCreated)
			io.WriteString(w, `{"status":"valid"}`)
		case "/orders":
			w.Header().Set("Location", authority.URL+"/order/1")
			w.WriteHeader(http.StatusCreated)
			io.WriteString(w, `{"status":"ready","identifiers":[{"type":"dns","value":"site.example.test"}]}`)
		default:
			t.Errorf("unexpected ACME request %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer authority.Close()
	b.p.DirectoryURL = authority.URL + "/directory"
	issuer := &Engine{Backend: b, Owner: "api", HTTPClient: authority.Client(), LegacyOrderTracking: true}
	domain := b.p.Domains[0]
	b.states[domain.Hostname] = State{Owner: issuer.Owner, LeaseUntil: time.Now().Add(LeaseDuration)}
	client, err := issuer.account(t.Context(), b.p)
	if err != nil {
		t.Fatal(err)
	}
	_, order, err := issuer.openOrder(t.Context(), client, b.p, domain)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = issuer.orderKey(t.Context(), b.p, domain, order); err != nil {
		t.Fatal(err)
	}
	if order.URI == "" || order.CertificateKey == "" || b.states[domain.Hostname].Order != nil {
		t.Fatal("legacy issuer did not keep ACME order and key in memory")
	}
}

func TestACMEAccountRegistrationRecoversWithThePersistedKey(t *testing.T) {
	b := fixtureBackend()
	var registrations atomic.Int32
	var authority *httptest.Server
	authority = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Replay-Nonce", base64.RawURLEncoding.EncodeToString([]byte(time.Now().String())))
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/directory":
			json.NewEncoder(w).Encode(map[string]string{"newNonce": authority.URL + "/nonce",
				"newAccount": authority.URL + "/account", "newOrder": authority.URL + "/orders"})
		case "/nonce":
			w.WriteHeader(http.StatusOK)
		case "/account":
			if registrations.Add(1) == 1 {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			w.Header().Set("Location", authority.URL+"/account/1")
			io.WriteString(w, `{"status":"valid"}`)
		default:
			t.Errorf("unexpected ACME request %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer authority.Close()
	b.p.DirectoryURL = authority.URL + "/directory"
	issuer := &Engine{Backend: b, Owner: "issuer", HTTPClient: authority.Client()}
	if _, err := issuer.account(t.Context(), b.p); err == nil {
		t.Fatal("lost registration response was reported as a success")
	}
	prior := b.states["account"]
	if prior.AccountKeyPEM == "" || prior.NextAttempt.IsZero() {
		t.Fatalf("account key and retry were not saved: key present=%t next=%v", prior.AccountKeyPEM != "", prior.NextAttempt)
	}
	replacement := &Engine{Backend: b, Owner: "replacement", HTTPClient: authority.Client(),
		Now: func() time.Time { return prior.NextAttempt.Add(time.Second) }}
	if _, err := replacement.account(t.Context(), b.p); err != nil {
		t.Fatal(err)
	}
	saved := b.states["account"]
	if registrations.Load() != 2 || saved.AccountKeyPEM != prior.AccountKeyPEM || saved.AccountURI != authority.URL+"/account/1" || !saved.NextAttempt.IsZero() {
		t.Fatal("replacement did not recover the same ACME account")
	}
}
