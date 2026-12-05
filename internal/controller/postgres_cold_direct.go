package controller

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	_ "embed"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math"
	"math/big"
	"net/http"
	"net/netip"
	"net/url"
	"path"
	"strings"
	"time"

	runtimepkg "fugue/internal/runtime"
)

//go:embed postgres_cold_direct.py
var coldDirectProgram string

const coldDirectMount = "/run/fugue-cold"
const coldDirectSeed = "/dst"
const coldDirectLifetime = 15 * time.Minute

type coldDirectGrant struct {
	Token       string `json:"token"`
	Certificate string `json:"certificate"`
	Control     string `json:"control_digest"`
	Directory   string `json:"directory"`
	ExpiresAt   int64  `json:"expires_at"`
	MaxBytes    int64  `json:"max_bytes"`
}

func makeColdDirectGrant(ev coldFileEvidence, now time.Time) (grant, cert, key []byte, err error) {
	if ev.Bytes <= 0 || ev.Files <= 0 || ev.Files > len(ev.MetadataEntries) ||
		ev.Bytes > math.MaxInt64-65536 ||
		int64(len(ev.MetadataEntries)) > (math.MaxInt64-65536-ev.Bytes)/65536 {
		return nil, nil, nil, fmt.Errorf("invalid cold copy source size evidence")
	}
	if digest, err := hex.DecodeString(ev.ControlDigest); err != nil || len(digest) != sha256.Size {
		return nil, nil, nil, fmt.Errorf("invalid cold copy control-file identity")
	}
	privateKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, nil, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return nil, nil, nil, err
	}
	leaf := &x509.Certificate{
		SerialNumber: serial, NotBefore: now.Add(-time.Minute), NotAfter: now.Add(coldDirectLifetime),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, leaf, &privateKey.PublicKey, privateKey)
	if err != nil {
		return nil, nil, nil, err
	}
	pk, err := x509.MarshalPKCS8PrivateKey(privateKey)
	if err != nil {
		return nil, nil, nil, err
	}
	var token [32]byte
	if _, err := rand.Read(token[:]); err != nil {
		return nil, nil, nil, err
	}
	pin := sha256.Sum256(der)
	grant, err = json.Marshal(coldDirectGrant{
		Token: hex.EncodeToString(token[:]), Certificate: hex.EncodeToString(pin[:]), Directory: path.Base(ev.DataPath),
		Control:   ev.ControlDigest,
		ExpiresAt: now.Add(coldDirectLifetime).Unix(), MaxBytes: ev.Bytes + int64(len(ev.MetadataEntries))*65536 + 65536,
	})
	return grant, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pk}), err
}

func coldDirectReceiver(ns, name, secret string, st *coldPostgresState, scheduling runtimepkg.SchedulingConstraints) map[string]any {
	spec := map[string]any{
		"restartPolicy": "Never", "automountServiceAccountToken": false,
		"activeDeadlineSeconds": int(coldDirectLifetime.Seconds()),
		"securityContext":       map[string]any{"seccompProfile": map[string]any{"type": "RuntimeDefault"}},
		"containers": []map[string]any{{
			"name": "receiver", "image": st.Image,
			"command":        []string{"python3", "-B", "-c", coldDirectProgram, "receive", coldDirectMount + "/grant", coldDirectSeed, coldDirectMount + "/cert", coldDirectMount + "/key"},
			"readinessProbe": map[string]any{"tcpSocket": map[string]any{"port": movableRWOCopyPort}, "periodSeconds": 2},
			"securityContext": map[string]any{"runAsUser": 0, "runAsGroup": 0, "allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true,
				"capabilities": map[string]any{"drop": []string{"ALL"}, "add": []string{"CHOWN", "DAC_OVERRIDE", "FOWNER", "FSETID"}}},
			"resources": map[string]any{"requests": map[string]string{"cpu": "25m", "memory": "64Mi"}, "limits": map[string]string{"memory": "512Mi"}},
			"volumeMounts": []map[string]any{
				{"name": "grant", "mountPath": coldDirectMount, "readOnly": true}, {"name": "data", "mountPath": coldDirectSeed},
			},
		}},
		"volumes": []map[string]any{
			{"name": "grant", "secret": map[string]any{"secretName": secret, "defaultMode": 0400}},
			{"name": "data", "persistentVolumeClaim": map[string]any{"claimName": st.SeedName}},
		},
	}
	applyMovableRWOScheduling(spec, scheduling)
	return movableRWOPodObject(ns, name, map[string]string{coldMigrationAnnotation: coldStateName(st.ServiceID)}, spec)
}

func execColdDirectSender(ctx context.Context, c *kubeClient, ns, pod, dataDir, address string, grant []byte, offline bool) (string, error) {
	ip, err := netip.ParseAddr(address)
	if err != nil || !ip.Is4() || ip.IsUnspecified() || ip.IsLoopback() {
		return "", fmt.Errorf("invalid cold receiver Pod address")
	}
	var out bytes.Buffer
	mode := "source"
	if offline {
		mode = "offline"
	}
	cmd := []string{"python3", "-B", "-c", coldDirectProgram, "send", dataDir, ip.String(), mode}
	if err := coldExecWithInput(ctx, c, ns, pod, "postgres", cmd, bytes.NewReader(grant), &out); err != nil {
		return "", err
	}
	digest, ok := strings.CutPrefix(strings.TrimSpace(out.String()), "FUGUE_STREAM_SHA256=")
	if !ok || len(digest) != 64 {
		return "", fmt.Errorf("cold sender did not report its verified stream digest")
	}
	if _, err := hex.DecodeString(digest); err != nil {
		return "", fmt.Errorf("invalid cold sender stream digest")
	}
	return digest, nil
}

func createColdDirectSecret(ctx context.Context, c *kubeClient, ns, plan string, grant, cert, key []byte) (string, string, error) {
	route := "/api/v1/namespaces/" + url.PathEscape(ns) + "/secrets"
	encoding := base64.StdEncoding
	var created struct {
		Metadata struct{ Name, UID string }
	}
	obj := map[string]any{
		"apiVersion": "v1", "kind": "Secret", "type": "Opaque", "immutable": true,
		"metadata": map[string]any{"namespace": ns, "generateName": "fugue-cold-transfer-", "labels": map[string]string{coldMigrationAnnotation: plan}},
		"data":     map[string]string{"grant": encoding.EncodeToString(grant), "cert": encoding.EncodeToString(cert), "key": encoding.EncodeToString(key)},
	}
	if _, err := c.doRequest(ctx, http.MethodPost, route, "application/json", obj, &created); err != nil {
		// Omit an admission response that might have echoed private material.
		return "", "", fmt.Errorf("cold transfer credential creation failed")
	}
	if created.Metadata.Name == "" || created.Metadata.UID == "" {
		return "", "", fmt.Errorf("cold transfer credential identity was not acknowledged")
	}
	return created.Metadata.Name, created.Metadata.UID, nil
}
