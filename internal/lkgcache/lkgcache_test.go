package lkgcache

import (
	"encoding/json"
	"fugue/internal/testkit"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestEnvelopeWriteReadValidatesHashAndExpiry(t *testing.T) {
	now := time.Date(2026, 7, 9, 10, 0, 0, 0, time.UTC)
	payload := []byte(`{"routes":[{"hostname":"api.example.com"}]}`)
	envelope, err := NewEnvelope("edge_route_bundle", "routegen_1", payload, now.Add(time.Hour), now)
	testkit.NoErrf(t, err, "new envelope: %v", err)
	path := filepath.Join(t.TempDir(), "edge-route-lkg.json")
	testkit.NoErr(t, WriteEnvelope(path, envelope, 2), "write envelope")
	decoded, gotPayload, err := ReadEnvelope(path, ReadEnvelopeOptions{Now: now.Add(time.Minute), ExpectedKind: "edge_route_bundle"})
	testkit.NoErrf(t, err, "read envelope: %v", err)
	testkit.Requiref(t, !(decoded.Generation != "routegen_1" || payloadHash(gotPayload) != payloadHash(payload)), "unexpected envelope: generation=%q payload=%s", decoded.Generation, gotPayload)
}

func TestEnvelopeRejectsCorruptionAndExpiry(t *testing.T) {
	now := time.Date(2026, 7, 9, 10, 0, 0, 0, time.UTC)
	envelope, err := NewEnvelope("dns_answer_bundle", "dnsgen_1", []byte(`{"records":[]}`), now.Add(time.Minute), now)
	testkit.NoErrf(t, err, "new envelope: %v", err)
	body, err := json.Marshal(envelope)
	testkit.NoErrf(t, err, "marshal envelope: %v", err)
	corrupt := strings.Replace(string(body), `"records":[]`, `"records":[1]`, 1)
	testkit.ErrContains(t, testkit.Err(DecodeEnvelope([]byte(corrupt), ReadEnvelopeOptions{Now: now})), "content hash mismatch", "expected content hash mismatch")
	testkit.ErrContains(t, testkit.Err(DecodeEnvelope(body, ReadEnvelopeOptions{Now: now.Add(2 * time.Minute)})), "expired", "expected expired envelope")
}

func TestEnvelopeSignatureHook(t *testing.T) {
	now := time.Date(2026, 7, 9, 10, 0, 0, 0, time.UTC)
	envelope, err := NewEnvelope("caddy_route_config", "caddygen_1", []byte(`{"apps":{}}`), now.Add(time.Hour), now)
	testkit.NoErrf(t, err, "new envelope: %v", err)
	body, err := json.Marshal(envelope)
	testkit.NoErrf(t, err, "marshal envelope: %v", err)
	testkit.ErrContains(t, testkit.Err(DecodeEnvelope(body, ReadEnvelopeOptions{Now: now, RequireSignature: true})), "signature is required", "expected signature requirement error")
	called := false
	testkit.NoErr(t, testkit.Err(DecodeEnvelope(body, ReadEnvelopeOptions{Now: now, VerifySignature: func(Envelope) error {
		called = true
		return nil
	}})), "signature hook should allow envelope")
	testkit.Require(t, called, "expected signature hook to be called")
}
