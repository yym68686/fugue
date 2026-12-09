package edge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/config"
	"fugue/internal/edgecontrol"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestEmptyGroupBootstrapsSignedBundleThenServesRealRoute(t *testing.T) {
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte("generic-edge-route-ok"))
	}))
	defer origin.Close()
	service, authorityName, authorityPort := bootstrapSignedGroupRoute(t, model.EdgeRouteIntent{
		Hostname: "bootstrap.example.test", RouteKind: model.EdgeRouteKindPlatform,
		UpstreamKind: model.EdgeRouteUpstreamKindMesh, UpstreamScope: model.EdgeRouteUpstreamScopeMesh,
		UpstreamURL: origin.URL, ServicePort: 80, Streaming: true,
	}, nil)
	request := httptest.NewRequest(http.MethodGet, "http://bootstrap.example.test/canary", nil)
	response := httptest.NewRecorder()
	service.ProxyHandler().ServeHTTP(response, request)
	if response.Code != http.StatusOK || strings.TrimSpace(response.Body.String()) != "generic-edge-route-ok" {
		t.Fatalf("real route canary failed: status=%d body=%q", response.Code, response.Body.String())
	}
	service.RouteBundleSource.URL = "https://" + net.JoinHostPort("wrong-authority.invalid", authorityPort) + edgecontrol.GroupBundleReadPathV1
	mustNoErr(t, service.installRouteBundleBootstrap())
	if err := service.SyncOnce(t.Context()); err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Fatalf("bootstrap accepted a wrong TLS identity (%s): %v", authorityName, err)
	}
}

func bootstrapSignedGroupRoute(t *testing.T, route model.EdgeRouteIntent, configure func(*Service)) (*Service, string, string) {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	groupID := "edge-group-test-bootstrap"
	edgeID := "edge-bootstrap-1"
	releaseEpoch := strings.Repeat("a", 40)
	activationFile := writeInventoryActivationFixture(t, now, groupID, model.EdgeSlotA, releaseEpoch)
	identityKeyringFile, _ := writeInventoryProducerKeyringFixture(t, groupID)

	service := NewServiceWithEdgeSources(config.EdgeConfig{
		EdgeID: edgeID, EdgeGroupID: groupID, EdgeSlot: model.EdgeSlotA, EdgeInstanceUID: "worker-bootstrap-uid",
		EdgeReleaseEpoch: releaseEpoch, FaultDomainID: "fault-domain-test-bootstrap", EdgePoolID: "edge-pool-test-bootstrap", APIURL: "http://core.invalid", EdgeToken: "bootstrap-heartbeat-token",
		HTTPTimeout: 2 * time.Second, CaddyEnabled: true,
	}, RouteBundleSourceConfig{}, InventoryProducerConfig{
		URL:              "http://edge-control-bootstrap.fugue-system.svc:8092" + edgecontrol.GroupAuthorityInventoryHeartbeatPathV1,
		AuthorityService: "edge-control-bootstrap", IdentityKeyringFile: identityKeyringFile,
		ActivationStateFile: activationFile, Interval: 30 * time.Second,
	}, log.New(io.Discard, "", 0))
	service.mu.Lock()
	service.snapshot = Status{
		Status: "unhealthy", Healthy: false, CaddyEnabled: true,
		LastError: `edge routes returned status 503: {"schema":"edge-control-error/v1","error":"group_bundle_unavailable"}`,
	}
	service.mu.Unlock()

	var heartbeat edgecontrol.GroupInventoryHeartbeat
	service.InventoryProducerHTTPClient = &http.Client{Transport: inventoryRoundTripFunc(func(request *http.Request) (*http.Response, error) {
		if request.Method == http.MethodGet {
			return inventoryJSONResponse(http.StatusServiceUnavailable, edgecontrol.AuthorityGroupStatus{GroupID: groupID}), nil
		}
		mustNoErr(t, json.NewDecoder(request.Body).Decode(&heartbeat))
		return inventoryJSONResponse(http.StatusCreated, edgecontrol.GroupInventoryHeartbeatReceipt{
			Schema: edgecontrol.GroupInventoryHeartbeatReceiptSchemaV1, GroupID: groupID, Sequence: 1,
			Generation: edgecontrol.ProducerInventoryEnvelopeGeneration(1), InventoryDigest: "sha256:" + strings.Repeat("1", 64),
			Authority: "edge-control", Publication: true, ProducerNodeID: edgeID, ProducerGeneration: 1,
		}), nil
	})}
	mustNoErr(t, service.InventoryHeartbeatOnce(context.Background()))
	instance := heartbeat.Inventory.Instances[0]
	testkit.Requiref(t, !(instance.ServingHealthy == nil || *instance.ServingHealthy || instance.EffectiveHealthy || instance.BootstrapEligibility == nil), "worker without a bundle claimed serving health: %+v", instance)

	store, err := edgecontrol.OpenPersistentGroupStore(privateBootstrapStateDir(t))
	mustNoErr(t, err)
	_, err = store.StoreGroupInventoryProducerHeartbeat(context.Background(), edgecontrol.GroupInventoryProducerIdentity{
		CredentialID: "bootstrap-inventory", TokenID: "bootstrap-token", NodeID: edgeID, GroupID: groupID,
	}, heartbeat, time.Now().UTC())
	mustNoErr(t, err)
	route.Generation, route.PathPrefix = "route-bootstrap-1", "/"
	route.TargetGroupMode, route.PinnedEdgeGroupID, route.MinHealthyEdgeNodes = model.EdgeRouteIntentGroupModePinnedGroup, groupID, 1
	route.RoutePolicy, route.TLSPolicy, route.OriginStatus = model.EdgeRoutePolicyEnabled, model.EdgeRouteTLSPolicyPlatform, model.EdgeRouteStatusActive
	route.CreatedAt, route.UpdatedAt = now, now
	intent := model.EdgeRouteIntentSnapshot{
		SchemaVersion: model.EdgeRouteIntentSchemaVersionV1, Generation: "route-intent-bootstrap-1", GeneratedAt: now,
		Routes: []model.EdgeRouteIntent{route},
	}
	compiler := edgecontrol.GroupShadowCompiler{Inventory: store, Ledger: store, Now: func() time.Time { return now }, InventoryMaxAge: edgecontrol.GroupInventoryHeartbeatMaxAge}
	compiled, err := compiler.Reconcile(context.Background(), intent, []string{groupID})
	testkit.Requiref(t, !(err != nil || compiled.Succeeded != 1), "bootstrap compile = %+v, %v", compiled, err)
	signingKey := bytes.Repeat([]byte{0x42}, 32)
	keyID := "bootstrap-signing-key-1"
	publisher := edgecontrol.GroupAuthorityPublisher{Store: store, Signer: bootstrapBundleSigner{key: signingKey, keyID: keyID}, Now: func() time.Time { return now }}
	published, err := publisher.Publish(context.Background(), compiled)
	testkit.Requiref(t, !(err != nil || published.Published != 1), "bootstrap publish = %+v, %v", published, err)

	readerToken := "bootstrap-reader-token-0123456789abcdef"
	readerDir := t.TempDir()
	readerDigest := sha256.Sum256([]byte(readerToken))
	readerKeyring := map[string]any{
		"schema": edgecontrol.GroupBundleReaderKeyringSchemaV1, "generation": 1, "edge_group_id": groupID,
		"credentials": []map[string]any{{
			"credential_id": "bootstrap-reader", "edge_id": edgeID, "token_digest": "sha256:" + hex.EncodeToString(readerDigest[:]),
			"not_before_unix": now.Add(-time.Minute).Unix(), "not_after_unix": now.Add(time.Hour).Unix(),
		}},
	}
	writePrivateJSON(t, filepath.Join(readerDir, groupID+".json"), readerKeyring)
	bundleHandler, err := edgecontrol.NewGroupBundleHandler(edgecontrol.GroupBundleHandlerConfig{Store: store, GroupIDs: []string{groupID}, KeyringDir: readerDir, Now: func() time.Time { return now }})
	mustNoErr(t, err)
	bundleServer := httptest.NewTLSServer(bundleHandler)
	t.Cleanup(bundleServer.Close)
	credentialDir := t.TempDir()
	tokenFile := filepath.Join(credentialDir, "token")
	mustNoErr(t, os.WriteFile(tokenFile, []byte(readerToken), 0o600))
	verifierFile := filepath.Join(credentialDir, "verifier.json")
	writeEdgeVerifierKeyring(t, verifierFile, groupID, keyID, signingKey)
	address, port, err := net.SplitHostPort(bundleServer.Listener.Addr().String())
	mustNoErr(t, err)
	caFile := filepath.Join(credentialDir, "authority-ca.crt")
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: bundleServer.Certificate().Raw})
	mustNoErr(t, os.WriteFile(caFile, ca, 0o600))
	// The certificate has this test SAN, which is not a resolvable name.
	// The Worker must reach the server by the literal bootstrap address.
	name := bundleServer.Certificate().DNSNames[0]
	service.RouteBundleSource = RouteBundleSourceConfig{
		URL:       "https://" + net.JoinHostPort(name, port) + edgecontrol.GroupBundleReadPathV1,
		TokenFile: tokenFile, VerifierKeyringFile: verifierFile, BootstrapIP: address, BootstrapCAFile: caFile,
	}
	if configure == nil {
		// The in-process bootstrap smoke test does not start a Caddy listener.
		service.Config.CaddyEnabled = false
	} else {
		configure(service)
	}
	mustNoErr(t, service.installRouteBundleBootstrap())
	mustNoErr(t, service.SyncOnce(context.Background()))
	nodeStatus, nodeHealthy, servingHealthy, bootstrapEligible := inventoryProducerHealth(service.Status(), service.Config)
	if nodeStatus != model.EdgeHealthHealthy || !nodeHealthy || !servingHealthy || bootstrapEligible {
		t.Fatalf("worker did not become serving only after signed bundle sync: status=%+v", service.Status())
	}
	return service, name, port
}

type bootstrapBundleSigner struct {
	key   []byte
	keyID string
}

func (signer bootstrapBundleSigner) SignGroupBundle(_ context.Context, _ string, bundle model.EdgeRouteBundle) (model.EdgeRouteBundle, error) {
	return bundleauth.SignEdgeRouteBundleWithKeyring(bundle, bundleauth.NewKeyring(string(signer.key), signer.keyID, "", "", nil), 30*time.Minute), nil
}

func privateBootstrapStateDir(t *testing.T) string {
	t.Helper()
	directory := filepath.Join(t.TempDir(), "state")
	mustNoErr(t, os.Mkdir(directory, 0o700))
	return directory
}

func writePrivateJSON(t *testing.T, path string, value any) {
	t.Helper()
	raw, err := json.Marshal(value)
	mustNoErr(t, err)
	mustNoErr(t, os.WriteFile(path, raw, 0o600))
}
