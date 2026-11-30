package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"time"

	"fugue/internal/productioncontrol"
)

func verifyOwnerApproval(args []string, now time.Time, emit func(any) error) error {
	if len(args) != 4 {
		return errors.New(usage)
	}
	submission, err := readSubmission(args[0])
	if err != nil {
		return err
	}
	raw, err := readFile(args[1], 4096, false)
	if err != nil {
		return err
	}
	approval, err := productioncontrol.DecodeApproval(raw)
	if err != nil {
		return err
	}
	pemBytes, err := readFile(args[3], 4096, false)
	if err != nil {
		return err
	}
	pemBytes = bytes.TrimSpace(pemBytes)
	block, remainder := pem.Decode(pemBytes)
	if block == nil || block.Type != "PUBLIC KEY" || len(block.Headers) != 0 ||
		len(bytes.TrimSpace(remainder)) != 0 || !bytes.HasPrefix(pemBytes, []byte("-----BEGIN PUBLIC KEY-----")) {
		return errors.New("approval verification requires one PEM public key")
	}
	parsed, err := x509.ParsePKIXPublicKey(block.Bytes)
	key, ok := parsed.(ed25519.PublicKey)
	if err != nil || !ok {
		return errors.New("owner public key must use Ed25519")
	}
	owners := productioncontrol.Approvers{
		args[2]: {ClusterID: submission.Intent.ClusterID, PublicKey: key},
	}
	if err := approval.Verify(submission.Intent, owners, now); err != nil {
		return err
	}
	return emit(struct {
		IntentDigest    string `json:"intentDigest"`
		KeyID           string `json:"keyId"`
		PublicKeyDigest string `json:"publicKeyDigest"`
		ExpiresAt       int64  `json:"expiresAtUnix"`
	}{
		IntentDigest: approval.IntentDigest, KeyID: approval.KeyID,
		PublicKeyDigest: fmt.Sprintf("sha256:%x", sha256.Sum256(block.Bytes)), ExpiresAt: approval.ExpiresAt,
	})
}
