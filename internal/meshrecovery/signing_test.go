package meshrecovery

import (
	"crypto/ed25519"
	"encoding/base64"
	"fugue/internal/testkit"
	"testing"
	"time"
)

func TestPeerDirectorySignatureRoundTrip(t *testing.T) {
	now := time.Date(2026, 5, 25, 12, 0, 0, 0, time.UTC)
	directory, err := SignPeerDirectory(PeerDirectory{Generation: "meshgen-1", Nodes: []MeshNode{{NodeID: "node-a", MeshIP: "100.64.0.10"}}}, "signing-key", "key-1", time.Minute, now)
	testkit.NoErrf(t, err, "sign directory: %v", err)
	testkit.Requiref(t, directory.Signature != "", "expected signature")
	testkit.NoErr(t, VerifyPeerDirectory(directory, "signing-key", "key-1", now.Add(30*time.Second)), "verify directory")
	directory.Nodes[0].MeshIP = "100.64.0.11"
	testkit.ErrIs(t, VerifyPeerDirectory(directory, "signing-key", "key-1", now.Add(30*time.Second)), ErrInvalidSignature, "expected invalid signature after tamper")
}

func TestGenerationManifestSignatureExpiry(t *testing.T) {
	now := time.Date(2026, 5, 25, 12, 0, 0, 0, time.UTC)
	manifest, err := SignGenerationManifest(GenerationManifest{Generation: "meshgen-reset", Mode: GenerationModeReset, LoginServer: "https://mesh.example.test", RejoinRequired: true}, "signing-key", "key-1", time.Minute, now)
	testkit.NoErrf(t, err, "sign generation: %v", err)
	testkit.ErrIs(t, VerifyGenerationManifest(manifest, "signing-key", "key-1", now.Add(2*time.Minute)), ErrExpiredManifest, "expected expired manifest")
	testkit.ErrIs(t, VerifyGenerationManifest(manifest, "signing-key", "other-key", now.Add(30*time.Second)), ErrKeyIDMismatch, "expected key id mismatch")
}

func TestEd25519PeerDirectorySignatureUsesPublicKeyVerification(t *testing.T) {
	now := time.Date(2026, 5, 25, 12, 0, 0, 0, time.UTC)
	publicKey, privateKey, err := ed25519.GenerateKey(nil)
	testkit.NoErrf(t, err, "generate key: %v", err)
	privateValue := "ed25519-private:" + base64.RawURLEncoding.EncodeToString(privateKey)
	publicValue := "ed25519-public:" + base64.RawURLEncoding.EncodeToString(publicKey)
	directory, err := SignPeerDirectory(PeerDirectory{Generation: "meshgen-ed25519", Nodes: []MeshNode{{NodeID: "node-a"}}}, privateValue, "key-ed25519", time.Minute, now)
	testkit.NoErrf(t, err, "sign directory: %v", err)
	testkit.NoErr(t, VerifyPeerDirectory(directory, publicValue, "key-ed25519", now), "verify directory with public key")
	testkit.ErrIs(t, testkit.Err(SignPeerDirectory(directory, publicValue, "key-ed25519", time.Minute, now)), ErrUnsupportedSigningKey, "expected public key signing to fail")
}
