package meshrecovery

import (
	"bytes"
	"encoding/json"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

func TestRecoveryAuthorityHeartbeatBuildsSignedDirectory(t *testing.T) {
	now := time.Date(2026, 5, 25, 12, 0, 0, 0, time.UTC)
	authority, err := NewRecoveryAuthority(RecoveryConfig{
		StatePath:         filepath.Join(t.TempDir(), "state.json"),
		Generation:        "meshgen-1",
		Mode:              GenerationModeNormal,
		LoginServer:       "https://mesh.example.test",
		SigningKey:        "signing-key",
		SigningKeyID:      "key-1",
		Token:             "token",
		DirectoryValidFor: time.Minute,
		ManifestValidFor:  time.Minute,
		NodeTTL:           time.Minute,
	}, nil)
	testkit.NoErrf(t, err, "new recovery authority: %v", err)
	authority.now = func() time.Time { return now }

	body, _ := json.Marshal(HeartbeatRequest{Node: MeshNode{
		NodeID:       "node-a",
		Hostname:     "node-a",
		Roles:        []string{"edge", "dns", "edge"},
		MeshIP:       "100.64.0.10",
		PublicIPv4:   "203.0.113.10",
		APIEndpoints: []string{"https://api.example.test"},
	}})
	req := httptest.NewRequest(http.MethodPost, "/mesh/heartbeat", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer token")
	rec := httptest.NewRecorder()
	authority.Handler().ServeHTTP(rec, req)
	testkit.Requiref(t, rec.Code == http.StatusOK, "heartbeat returned %d: %s", rec.Code, rec.Body.String())

	var resp HeartbeatResponse
	testkit.NoErr(t, json.Unmarshal(rec.Body.Bytes(), &resp), "decode heartbeat response")
	testkit.NoErr(t, VerifyPeerDirectory(resp.Directory, "signing-key", "key-1", now), "verify directory")
	testkit.NoErr(t, VerifyGenerationManifest(resp.Generation, "signing-key", "key-1", now), "verify generation")
	testkit.Requiref(t, len(resp.Directory.Nodes) == 1, "expected one node, got %#v", resp.Directory.Nodes)
	node := resp.Directory.Nodes[0]
	testkit.Requiref(t, !(node.NodeID != "node-a" || node.Status != NodeStatusHealthy || len(node.Roles) != 2), "unexpected node entry: %#v", node)
}

func TestRecoveryAuthorityRequiresTokenWhenConfigured(t *testing.T) {
	authority, err := NewRecoveryAuthority(RecoveryConfig{
		SigningKey:   "signing-key",
		SigningKeyID: "key-1",
		Token:        "token",
	}, nil)
	testkit.NoErrf(t, err, "new recovery authority: %v", err)
	req := httptest.NewRequest(http.MethodPost, "/mesh/heartbeat", bytes.NewReader([]byte(`{"node":{"node_id":"node-a"}}`)))
	rec := httptest.NewRecorder()
	authority.Handler().ServeHTTP(rec, req)
	testkit.Requiref(t, rec.Code == http.StatusUnauthorized, "expected unauthorized, got %d", rec.Code)
}

func TestRecoveryAuthorityResetRejoinReturnsAuthKey(t *testing.T) {
	now := time.Date(2026, 5, 25, 12, 0, 0, 0, time.UTC)
	authority, err := NewRecoveryAuthority(RecoveryConfig{
		Generation:       "meshgen-reset",
		Mode:             GenerationModeReset,
		LoginServer:      "https://mesh.example.test",
		SigningKey:       "signing-key",
		SigningKeyID:     "key-1",
		Token:            "token",
		RejoinAuthKey:    "tskey-auth-redacted",
		ManifestValidFor: time.Minute,
	}, nil)
	testkit.NoErrf(t, err, "new recovery authority: %v", err)
	authority.now = func() time.Time { return now }

	req := httptest.NewRequest(http.MethodPost, "/mesh/rejoin", bytes.NewReader([]byte(`{}`)))
	req.Header.Set("Authorization", "Bearer token")
	rec := httptest.NewRecorder()
	authority.Handler().ServeHTTP(rec, req)
	testkit.Requiref(t, rec.Code == http.StatusOK, "rejoin returned %d: %s", rec.Code, rec.Body.String())
	var resp RejoinResponse
	testkit.NoErr(t, json.Unmarshal(rec.Body.Bytes(), &resp), "decode rejoin response")
	testkit.Requiref(t, resp.AuthKey == "tskey-auth-redacted", "expected rejoin auth key")
	testkit.Requiref(t, resp.Generation.RejoinRequired, "expected rejoin required")
}
