package sshcontrol

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"time"

	"fugue/internal/managedssh"
	"fugue/internal/sshdeployment"
	"fugue/internal/sshnode"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const nodeLeafLifetime = 24 * time.Hour
const nodeRotationThreshold = 12 * time.Hour

func nodeTLSResources(slot managedssh.ServingSlot, now time.Time, state map[string][]byte) (map[string][]byte, []corev1.Secret, error) {
	saved := func(role string, data map[string][]byte) corev1.Secret {
		return corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: role, Namespace: slot.Namespace, Labels: slotLabels(slot)},
			Type: corev1.SecretTypeOpaque, Data: data}
	}
	next := map[string][]byte{}
	for key, value := range state {
		next[key] = value
	}
	if state == nil {
		template := &x509.Certificate{
			Subject: pkix.Name{CommonName: "Fugue node SSH slot " + slot.ID}, NotBefore: now.Add(-time.Minute),
			NotAfter: now.AddDate(1, 0, 0), IsCA: true, BasicConstraintsValid: true, MaxPathLenZero: true,
			KeyUsage: x509.KeyUsageCertSign,
		}
		var err error
		next["ca.pem"], next["ca.key"], err = issueNodeCertificate(template, nil, nil, nil)
		if err != nil {
			return nil, nil, err
		}
	}
	caPair, err := tls.X509KeyPair(next["ca.pem"], next["ca.key"])
	if err != nil || caPair.Leaf == nil || !caPair.Leaf.IsCA || !caPair.Leaf.BasicConstraintsValid ||
		caPair.Leaf.Subject.CommonName != "Fugue node SSH slot "+slot.ID ||
		now.Before(caPair.Leaf.NotBefore) || !now.Add(nodeLeafLifetime).Before(caPair.Leaf.NotAfter) {
		return nil, nil, managedssh.ErrConfiguration
	}
	caKey, ok := caPair.PrivateKey.(ed25519.PrivateKey)
	if !ok {
		return nil, nil, managedssh.ErrConfiguration
	}
	defer clear(caKey)
	ca := caPair.Leaf
	for _, prefix := range []string{"agent", "gateway"} {
		var renewalKey ed25519.PrivateKey
		usage := x509.ExtKeyUsageClientAuth
		dns := ""
		if prefix == "agent" {
			usage, dns = x509.ExtKeyUsageServerAuth, slot.Release.NodeIdentity
		}
		if state != nil {
			leaf, err := nodeLeaf(next[prefix+".crt"], ca, usage)
			pair, pairErr := tls.X509KeyPair(next[prefix+".crt"], next[prefix+".key"])
			if err != nil || pairErr != nil || pair.Leaf == nil || !bytes.Equal(leaf.Raw, pair.Leaf.Raw) ||
				leaf.Subject.CommonName != prefix+" "+slot.ID || (dns != "" && leaf.VerifyHostname(dns) != nil) || now.Before(leaf.NotBefore) {
				return nil, nil, managedssh.ErrConfiguration
			}
			if leaf.NotAfter.After(now.Add(nodeRotationThreshold)) {
				continue
			}
			var ok bool
			renewalKey, ok = pair.PrivateKey.(ed25519.PrivateKey)
			if !ok {
				return nil, nil, managedssh.ErrConfiguration
			}
		}
		template := &x509.Certificate{
			Subject: pkix.Name{CommonName: prefix + " " + slot.ID}, NotBefore: now.Add(-time.Minute), NotAfter: now.Add(nodeLeafLifetime),
			KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage}, BasicConstraintsValid: true,
		}
		if dns != "" {
			template.DNSNames = []string{dns}
		}
		next[prefix+".crt"], next[prefix+".key"], err = issueNodeCertificate(template, ca, caKey, renewalKey)
		clear(renewalKey)
		if err != nil {
			return nil, nil, err
		}
	}
	leaf, err := nodeLeaf(next["gateway.crt"], ca, x509.ExtKeyUsageClientAuth)
	if err != nil || !leaf.NotAfter.After(now) {
		return nil, nil, managedssh.ErrConfiguration
	}
	digest := sha256.Sum256(leaf.RawSubjectPublicKeyInfo)
	policy := sshnode.Policy{Schema: sshnode.LocalPolicySchema, Bindings: []sshnode.Binding{
		{
			PeerSHA256: hex.EncodeToString(digest[:]), Target: slot.Artifact.Configuration.Target,
			ExpiresAt: slot.Artifact.Configuration.ValidUntil,
		},
	}}
	policyJSON, err := json.Marshal(policy)
	if err != nil {
		return nil, nil, err
	}
	return next, []corev1.Secret{
		saved(sshdeployment.NodeSecretName(slot.ID), map[string][]byte{"ca.pem": next["ca.pem"], "tls.crt": next["agent.crt"], "tls.key": next["agent.key"], "policy.json": policyJSON}),
		saved(sshdeployment.GatewaySecretName(slot.ID), map[string][]byte{"ca.pem": next["ca.pem"], "tls.crt": next["gateway.crt"], "tls.key": next["gateway.key"]}),
	}, nil
}

func issueNodeCertificate(template, issuer *x509.Certificate, authority, existing ed25519.PrivateKey) ([]byte, []byte, error) {
	var err error
	private := existing
	if private == nil {
		_, private, err = ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return nil, nil, err
		}
		defer clear(private)
	}
	template.SerialNumber, err = rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		return nil, nil, err
	}
	if template.SerialNumber.Sign() == 0 {
		template.SerialNumber.SetInt64(1)
	}
	if issuer == nil {
		issuer, authority = template, private
	}
	raw, err := x509.CreateCertificate(rand.Reader, template, issuer, private.Public(), authority)
	if err != nil {
		return nil, nil, err
	}
	key, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		return nil, nil, err
	}
	defer clear(key)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: raw}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}), nil
}

func nodeLeaf(encoded []byte, ca *x509.Certificate, usage x509.ExtKeyUsage) (*x509.Certificate, error) {
	block, rest := pem.Decode(encoded)
	if block == nil || len(bytes.TrimSpace(rest)) != 0 || block.Type != "CERTIFICATE" {
		return nil, managedssh.ErrConfiguration
	}
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil || leaf.IsCA || leaf.CheckSignatureFrom(ca) != nil || len(leaf.ExtKeyUsage) != 1 || leaf.ExtKeyUsage[0] != usage {
		return nil, managedssh.ErrConfiguration
	}
	return leaf, nil
}

// Refresh an already provisioned binding before workload resolution or readiness
// can delay the full apply path. Only the expiry of this exact, pinned target
// changes. Creation and key rotation still belong to provisionNodeCredentials.
func (runtime *KubernetesRuntime) publishNodeAuthorization(ctx context.Context, slot managedssh.ServingSlot) error {
	client := runtime.client.CoreV1().Secrets(slot.Namespace)
	name := sshdeployment.NodeSecretName(slot.ID)
	current, err := client.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return safeResourceError("Secret", name, err)
	}
	if !ownedSlotLabels(current.Labels, slot) || current.DeletionTimestamp != nil {
		return managedssh.ErrUnauthorized
	}
	var policy sshnode.Policy
	if err := json.Unmarshal(current.Data["policy.json"], &policy); err != nil ||
		policy.Schema != sshnode.LocalPolicySchema || len(policy.Bindings) != 1 ||
		policy.Bindings[0].Target != slot.Artifact.Configuration.Target || policy.Bindings[0].ExpiresAt.IsZero() {
		return managedssh.ErrConfiguration
	}
	binding := &policy.Bindings[0]
	pin, err := hex.DecodeString(binding.PeerSHA256)
	if err != nil || len(pin) != sha256.Size || hex.EncodeToString(pin) != binding.PeerSHA256 {
		return managedssh.ErrConfiguration
	}
	deadline := slot.Artifact.Configuration.ValidUntil
	if binding.ExpiresAt.Equal(deadline) {
		return nil
	}
	if deadline.Before(binding.ExpiresAt) {
		return managedssh.ErrGeneration
	}
	binding.ExpiresAt = deadline
	encoded, err := json.Marshal(policy)
	if err != nil {
		return err
	}
	updated := current.DeepCopy()
	updated.Data["policy.json"] = encoded
	_, err = client.Update(ctx, updated, metav1.UpdateOptions{FieldManager: "fugue-managed-ssh"})
	return safeResourceError("Secret", name, err)
}

// Persist issuance first. A renewal retains the slot-specific public key so
// either still-valid leaf is accepted even if the kubelet projects the agent
// and gateway Secrets in different orders. Replacing a key requires a new slot.
func (runtime *KubernetesRuntime) provisionNodeCredentials(ctx context.Context, slot managedssh.ServingSlot) error {
	client := runtime.client.CoreV1().Secrets(slot.Namespace)
	name := slot.ID + "-node-issuer"
	current, err := client.Get(ctx, name, metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return safeResourceError("Secret", name, err)
	}
	var state map[string][]byte
	if err == nil {
		if !ownedSlotLabels(current.Labels, slot) || current.DeletionTimestamp != nil || len(current.Data) < 6 {
			return managedssh.ErrUnauthorized
		}
		state = current.Data
	} else {
		for _, derived := range []string{sshdeployment.NodeSecretName(slot.ID), sshdeployment.GatewaySecretName(slot.ID)} {
			if _, err := client.Get(ctx, derived, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				if err != nil {
					return safeResourceError("Secret", derived, err)
				}
				return managedssh.ErrIdentityChange
			}
		}
	}
	next, resources, err := nodeTLSResources(slot, time.Now().UTC(), state)
	if err != nil {
		return err
	}
	if state == nil {
		_, err = client.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: slot.Namespace, Labels: slotLabels(slot)},
			Type: corev1.SecretTypeOpaque, Data: next}, metav1.CreateOptions{FieldManager: "fugue-managed-ssh"})
	} else if !equalNodeCredentials(state, next) {
		updated := current.DeepCopy()
		updated.Data = next
		_, err = client.Update(ctx, updated, metav1.UpdateOptions{FieldManager: "fugue-managed-ssh"})
	}
	if err != nil {
		return safeResourceError("Secret", name, err)
	}
	for _, secret := range resources {
		if err := runtime.applySecret(ctx, slot, secret); err != nil {
			return err
		}
	}
	return nil
}

func equalNodeCredentials(left, right map[string][]byte) bool {
	if len(left) != len(right) {
		return false
	}
	for key, value := range left {
		if !bytes.Equal(value, right[key]) {
			return false
		}
	}
	return true
}
