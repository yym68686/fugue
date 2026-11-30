package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fugue/internal/productioncontrol"
)

func TestSignExecutionWitnessBindsExactObservedFileAndOriginalTime(t *testing.T) {
	now := time.Unix(1760000000, 0)
	d := func(letter string) string { return "sha256:" + strings.Repeat(letter, 64) }
	draft := productioncontrol.ExecutionWitness{
		Kind: productioncontrol.TerminalWitness, KeyID: "provider-observer", ClusterID: "cluster-a",
		ResourceID: productioncontrol.FrontWorkerResource("fugue-system", "edge-group-a"),
		Generation: 4, VerifiedDigest: d("a"), ObservationDigest: d("b"), AuthorityDigest: d("c"),
		ObservedAt: now.Add(-time.Minute).Unix(), IntentDigest: d("d"), ApprovalDigest: d("e"), Fence: 7,
		Outcome: productioncontrol.Applied,
	}
	raw, err := json.Marshal(draft)
	if err != nil {
		t.Fatal(err)
	}
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	jsonPath, keyPath := filepath.Join(dir, "draft.json"), filepath.Join(dir, "observer.pem")
	if err := os.WriteFile(jsonPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}), 0o600); err != nil {
		t.Fatal(err)
	}
	reviewed := fmt.Sprintf("sha256:%x", sha256.Sum256(raw))
	var out bytes.Buffer
	args := []string{"sign-execution-witness", jsonPath, reviewed, keyPath, "2m"}
	if err := run(t.Context(), args, &out, func() time.Time { return now }); err != nil {
		t.Fatal(err)
	}
	var got productioncontrol.ExecutionWitness
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	input, err := got.SigningInput()
	if err != nil || !ed25519.Verify(pub, input, got.Signature) {
		t.Fatalf("output lacks a valid observer signature: %v", err)
	}
	canonical, _, err := productioncontrol.EncodeExecutionWitness(got)
	if err != nil || !bytes.Equal(canonical, out.Bytes()) || got.ObservedAt != draft.ObservedAt || got.ExpiresAt != now.Add(time.Minute).Unix() {
		t.Fatalf("output did not preserve observation time or canonical bytes: %v", err)
	}
	out.Reset()
	args[4] = "1m"
	if err := run(t.Context(), args, &out, func() time.Time { return now }); err == nil || out.Len() > 0 {
		t.Fatal("stale observation produced a signature")
	}
	args[4], args[2] = "2m", d("f")
	if err := run(t.Context(), args, &out, func() time.Time { return now }); err == nil || out.Len() > 0 {
		t.Fatal("unreviewed observation produced a signature")
	}
}

func TestOfflineApprovalRequiresExactReviewedSubmission(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1760000000, 0)
	clock := func() time.Time { return now }
	payload := []byte("exact immutable execution bundle")
	current, target := "sha256:"+strings.Repeat("a", 64), "sha256:"+strings.Repeat("c", 64)
	intent, err := productioncontrol.NewIntent("cluster-a", "kubernetes/demo/deployment/app", "request-1",
		productioncontrol.ComponentRelease, 9, current, target, current, payload)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(productioncontrol.Submission{Intent: intent, Payload: payload})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	submission := filepath.Join(dir, "submission.json")
	if err := os.WriteFile(submission, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	private := filepath.Join(dir, "owner.pem")
	if err := os.WriteFile(private, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := run(ctx, []string{"inspect", submission}, &out, clock); err != nil {
		t.Fatal(err)
	}
	var review struct {
		Digest string
		Intent productioncontrol.Intent
	}
	if err := json.Unmarshal(out.Bytes(), &review); err != nil || review.Intent != intent || !strings.HasPrefix(review.Digest, "sha256:") {
		t.Fatalf("inspection did not bind the intent: %+v, %v", review, err)
	}
	args := []string{"sign", submission, review.Digest, "owner-a", private, "10m"}
	expectRefusal := func() {
		t.Helper()
		out.Reset()
		if err := run(ctx, args, &out, clock); err == nil || out.Len() != 0 {
			t.Fatalf("invalid approval produced output or no error: %v", err)
		}
	}
	args[2] = current
	expectRefusal()
	args[2] = review.Digest
	args[5] = "25h"
	expectRefusal()
	args[5] = "10m"
	if err := os.Chmod(private, 0o644); err != nil {
		t.Fatal(err)
	}
	expectRefusal()
	if err := os.Chmod(private, 0o600); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(dir, "alias.pem")
	if err := os.Symlink(private, alias); err != nil {
		t.Fatal(err)
	}
	args[4] = alias
	expectRefusal()
	args[4] = private
	altered, err := json.Marshal(productioncontrol.Submission{Intent: intent, Payload: []byte("changed payload")})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(submission, altered, 0o600); err != nil {
		t.Fatal(err)
	}
	expectRefusal()
	if err := os.WriteFile(submission, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run(ctx, args, &out, clock); err != nil {
		t.Fatal(err)
	}
	approval, err := productioncontrol.DecodeApproval(out.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	owners := productioncontrol.Approvers{"owner-a": {ClusterID: intent.ClusterID, PublicKey: pub}}
	if err := approval.Verify(intent, owners, now); err != nil {
		t.Fatal(err)
	}
	approvalPath := filepath.Join(dir, "approval.json")
	if err := os.WriteFile(approvalPath, out.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	publicDER, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	publicPath := filepath.Join(dir, "owner-public.pem")
	if err := os.WriteFile(publicPath, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: publicDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	wrongPublic, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	wrongDER, err := x509.MarshalPKIXPublicKey(wrongPublic)
	if err != nil {
		t.Fatal(err)
	}
	wrongPath := filepath.Join(dir, "wrong-public.pem")
	if err := os.WriteFile(wrongPath, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: wrongDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	check := []string{"verify-approval", submission, approvalPath, "owner-a", publicPath}
	out.Reset()
	if err := run(ctx, check, &out, clock); err != nil {
		t.Fatal(err)
	}
	var verified struct {
		IntentDigest, KeyID, PublicKeyDigest string
		ExpiresAt                            int64 `json:"expiresAtUnix"`
	}
	if err := json.Unmarshal(out.Bytes(), &verified); err != nil || verified.IntentDigest != review.Digest ||
		verified.KeyID != "owner-a" || verified.PublicKeyDigest != fmt.Sprintf("sha256:%x", sha256.Sum256(publicDER)) ||
		verified.ExpiresAt != approval.ExpiresAt {
		t.Fatalf("unexpected offline verification report: %+v, %v", verified, err)
	}
	for _, test := range []struct {
		name, keyID, keyFile string
		at                   time.Time
	}{
		{name: "expired", keyID: "owner-a", keyFile: publicPath, at: now.Add(10 * time.Minute)},
		{name: "wrong owner", keyID: "owner-b", keyFile: publicPath, at: now},
		{name: "wrong public key", keyID: "owner-a", keyFile: wrongPath, at: now},
		{name: "private key", keyID: "owner-a", keyFile: private, at: now},
	} {
		t.Run(test.name, func(t *testing.T) {
			args := []string{"verify-approval", submission, approvalPath, test.keyID, test.keyFile}
			out.Reset()
			if err := run(ctx, args, &out, func() time.Time { return test.at }); err == nil || out.Len() != 0 {
				t.Fatalf("invalid approval was accepted: %v", err)
			}
		})
	}
}

func TestSignRegistryRehomeAdmissionBindsExactFreshObservation(t *testing.T) {
	now := time.Unix(1760000000, 0)
	d := func(s string) string { return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(s))) }
	proof := productioncontrol.RegistryRehomeAdmission{
		ClusterID: "fixture", ResourceID: "kubernetes/fixture/deployment/example", Fence: 1,
		IntentDigest: d("intent"), ApprovalDigest: d("approval"), PolicyScope: d("policy"), ProviderWrite: d("write"),
		EndpointAdmission: d("endpoint"), LegacyRevocation: d("revocation"), LegacyRequestDrain: d("drain"),
		ForwardNodePull: d("forward"), RollbackNodePull: d("rollback"), RegistryRetention: d("retention"),
		ObservedAt: now.Add(-time.Minute).Unix(),
	}
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	draftPath, keyPath := filepath.Join(dir, "admission.json"), filepath.Join(dir, "observer.pem")
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}), 0o600); err != nil {
		t.Fatal(err)
	}
	writeDraft := func(proof productioncontrol.RegistryRehomeAdmission) string {
		t.Helper()
		raw, err := json.Marshal(proof)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(draftPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		return d(string(raw))
	}
	var out bytes.Buffer
	clock := func() time.Time { return now }
	args := []string{"sign-registry-rehome-admission", draftPath, writeDraft(proof), keyPath, "2m"}
	if err := run(t.Context(), args, &out, clock); err != nil {
		t.Fatal(err)
	}
	var signed productioncontrol.RegistryRehomeAdmission
	if err := json.Unmarshal(out.Bytes(), &signed); err != nil {
		t.Fatal(err)
	}
	message, err := signed.SigningInput()
	if err != nil || !ed25519.Verify(pub, message, signed.Signature) || signed.ExpiresAt != now.Add(time.Minute).Unix() ||
		signed.ProviderWrite != proof.ProviderWrite || signed.ObservedAt != proof.ObservedAt {
		t.Fatalf("invalid signed admission: %v", err)
	}
	wire, _, err := productioncontrol.EncodeRegistryRehomeAdmission(signed)
	if err != nil || !bytes.Equal(wire, out.Bytes()) {
		t.Fatalf("noncanonical admission output: %v", err)
	}
	for _, change := range []struct {
		name string
		edit func(*productioncontrol.RegistryRehomeAdmission)
	}{
		{"stale", func(p *productioncontrol.RegistryRehomeAdmission) { p.ObservedAt = now.Add(-2 * time.Minute).Unix() }},
		{"pre-signed", func(p *productioncontrol.RegistryRehomeAdmission) { p.Signature = signed.Signature }},
		{"missing revocation", func(p *productioncontrol.RegistryRehomeAdmission) { p.LegacyRevocation = "" }},
	} {
		t.Run(change.name, func(t *testing.T) {
			invalid := proof
			change.edit(&invalid)
			args[2] = writeDraft(invalid)
			out.Reset()
			if err := run(t.Context(), args, &out, clock); err == nil || out.Len() != 0 {
				t.Fatal("signed invalid admission")
			}
		})
	}
}

func TestSignRegistryRehomeNoWriteBindsReviewedDraft(t *testing.T) {
	now := time.Unix(1760000000, 0)
	d := func(s string) string { return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(s))) }
	proof := productioncontrol.RegistryRehomeNoWriteEvidence{
		ClusterID: "fixture", ResourceID: "kubernetes/fixture/deployment/example", IntentDigest: d("intent"), ApprovalDigest: d("approval"),
		Fence: 1, AdmissionDigest: d("admission"), ArchiveDigest: d("archive"), ReadbackDigest: d("readback"),
		EndpointFreeze: d("freeze"), WriterRevocation: d("revocation"), RequestDrain: d("drain"), ServingHealth: d("health"),
		ObservedAt: now.Add(-time.Minute).Unix(),
	}
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "observer.pem")
	draftPath := filepath.Join(dir, "closure.json")
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}), 0o600); err != nil {
		t.Fatal(err)
	}
	draft, err := json.Marshal(proof)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(draftPath, draft, 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	args := []string{"sign-registry-rehome-no-write", draftPath, d(string(draft)), keyPath, "2m"}
	clock := func() time.Time { return now }
	if err := run(t.Context(), args, &out, clock); err != nil {
		t.Fatal(err)
	}
	var got productioncontrol.RegistryRehomeNoWriteEvidence
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	message, err := got.SigningInput()
	if err != nil || !ed25519.Verify(pub, message, got.Signature) || got.ObservedAt != proof.ObservedAt || got.ExpiresAt != now.Add(time.Minute).Unix() {
		t.Fatalf("invalid signed closure: %v", err)
	}
	out.Reset()
	args[2] = d("different review")
	if err := run(t.Context(), args, &out, clock); err == nil || out.Len() != 0 {
		t.Fatal("unreviewed closure was signed")
	}
	duplicate := append(append([]byte(nil), draft[:len(draft)-1]...), []byte(`,"fence":1}`)...)
	if err := os.WriteFile(draftPath, duplicate, 0o600); err != nil {
		t.Fatal(err)
	}
	args[2] = d(string(duplicate))
	if err := run(t.Context(), args, &out, clock); err == nil || out.Len() != 0 {
		t.Fatal("ambiguous closure was signed")
	}
}

func TestSignRegistryRehomeAppliedBindsReviewedServingAndCustody(t *testing.T) {
	now := time.Unix(1760000000, 0)
	d := func(s string) string { return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(s))) }
	proof := productioncontrol.RegistryRehomeAppliedEvidence{
		ClusterID: "fixture", ResourceID: "kubernetes/fixture/deployment/example", Fence: 1,
		IntentDigest: d("intent"), ApprovalDigest: d("approval"), AdmissionDigest: d("admission"),
		BaselineDigest: d("baseline"), BundleDigest: d("bundle"), ReadbackDigest: d("readback"),
		ServingEvent: d("serving event"), ServingState: d("serving state"), EndpointFreeze: d("freeze"),
		WriterRevocation: d("revocation"), RequestDrain: d("drain"), BackupReadback: d("backup"),
		ObservedAt: now.Add(-time.Minute).Unix(),
	}
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	draftPath, keyPath := filepath.Join(dir, "closure.json"), filepath.Join(dir, "observer.pem")
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}), 0o600); err != nil {
		t.Fatal(err)
	}
	writeDraft := func(proof productioncontrol.RegistryRehomeAppliedEvidence) string {
		t.Helper()
		raw, err := json.Marshal(proof)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(draftPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		return d(string(raw))
	}
	reviewed := writeDraft(proof)
	var out bytes.Buffer
	args := []string{"sign-registry-rehome-applied", draftPath, reviewed, keyPath, "2m"}
	clock := func() time.Time { return now }
	if err := run(t.Context(), args, &out, clock); err != nil {
		t.Fatal(err)
	}
	var got productioncontrol.RegistryRehomeAppliedEvidence
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	input, err := got.SigningInput()
	if err != nil || !ed25519.Verify(pub, input, got.Signature) {
		t.Fatalf("invalid observer signature: %v", err)
	}
	canonical, _, err := productioncontrol.EncodeRegistryRehomeAppliedEvidence(got)
	if err != nil || !bytes.Equal(canonical, out.Bytes()) || got.ObservedAt != proof.ObservedAt || got.ExpiresAt != now.Add(time.Minute).Unix() {
		t.Fatalf("invalid applied closure output: %v", err)
	}
	out.Reset()
	proof.BackupReadback = proof.WriterRevocation
	bad := writeDraft(proof)
	if err := run(t.Context(), args, &out, clock); err == nil || out.Len() != 0 {
		t.Fatal("signed modified draft bytes")
	}
	args[2] = bad
	if err := run(t.Context(), args, &out, clock); err == nil || out.Len() != 0 {
		t.Fatal("signed applied closure without separate backup evidence")
	}
}
