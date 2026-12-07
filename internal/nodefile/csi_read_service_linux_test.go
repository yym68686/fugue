//go:build linux

package nodefile

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	cri "k8s.io/cri-api/pkg/apis/runtime/v1"
)

type volumeSourceFunc func(context.Context, Target, string) (CSILiveVolume, error)

func (f volumeSourceFunc) ObserveNodeFileVolume(ctx context.Context, target Target, mount string) (CSILiveVolume, error) {
	return f(ctx, target, mount)
}

func TestReadServiceChecksCurrentEnrollmentAndOnlyAdmitsReads(t *testing.T) {
	e, pod, claim, volume := nodeFileVolumeFixture()
	key, private, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	doc, err := json.Marshal(csiEnrollmentDocument{Schema: csiEnrollmentVersion, Claim: claim.Name, Volume: e})
	if err != nil {
		t.Fatal(err)
	}
	policy := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "enrollment", Namespace: "control", UID: "incarnation", ResourceVersion: "1"},
		Data:       map[string]string{csiEnrollmentDataKey: string(doc)},
	}
	var policyReads, sourceReads int
	current := policy
	s := CSIReadService{
		Node: e.Target.Node, Identity: "node.fixture.invalid", ClientIdentity: "api.fixture.invalid",
		SigningKeyID: "fixture", SigningKey: key, Parallel: 1,
		Enrollment: ExactCSIVolumeEnrollment{
			Namespace: policy.Namespace, Name: policy.Name, UID: policy.UID,
			Policies: filePolicyGetFunc(func(context.Context, string, metav1.GetOptions) (*corev1.ConfigMap, error) {
				policyReads++
				return current, nil
			}),
		},
		Resolver: CSIReadMountResolver{
			Node: e.Target.Node, KubeletRoot: t.TempDir(),
			Source: volumeSourceFunc(func(context.Context, Target, string) (CSILiveVolume, error) {
				sourceReads++
				// No attachment means this apparent Pod and volume may not be read.
				return CSILiveVolume{Enrollment: e, Pod: pod, Claim: claim, Volume: volume}, nil
			}),
			Runtime: containerStatusFunc(func(context.Context, *cri.ContainerStatusRequest) (*cri.ContainerStatusResponse, error) {
				t.Fatal("unproven mount must not reach CRI")
				return nil, ErrUnauthorized
			}),
		},
	}
	server, err := s.HTTPServer(&tls.Config{ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: x509.NewCertPool()})
	if err != nil {
		t.Fatal(err)
	}
	peer := &x509.Certificate{DNSNames: []string{s.ClientIdentity}}
	do := func(req Request, mountPath string, wantPolicyReads, wantSourceReads int) {
		t.Helper()
		b := Binding{Target: e.Target, MountID: e.MountID, MountPath: mountPath, PodName: e.PodName, Request: req}
		grant, err := SignGrant(private, s.SigningKeyID, s.Identity, b, time.Now().Add(-time.Second), 10*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(FileEnvelope{Request: req, Grant: grant})
		if err != nil {
			t.Fatal(err)
		}
		policyReads, sourceReads = 0, 0
		r := httptest.NewRequest(http.MethodPost, FileRoute, bytes.NewReader(raw))
		r.Header.Set("Content-Type", "application/json")
		r.TLS = &tls.ConnectionState{Version: tls.VersionTLS13, PeerCertificates: []*x509.Certificate{peer}, VerifiedChains: [][]*x509.Certificate{{peer}}}
		w := httptest.NewRecorder()
		server.Handler.ServeHTTP(w, r)
		if w.Code != http.StatusForbidden || policyReads != wantPolicyReads || sourceReads != wantSourceReads {
			t.Fatalf("%s: status=%d policy=%d mount=%d", req.Operation, w.Code, policyReads, sourceReads)
		}
	}
	do(Request{Operation: Remove, Path: "file"}, e.ContainerPath, 0, 0)
	do(Request{Operation: List, Path: ".", Options: Options{Depth: 2}}, e.ContainerPath, 0, 0)
	read := Request{Operation: Read, Path: "file", Options: Options{ReadMaxBytes: 32}}
	do(read, e.ContainerPath, 1, 1)
	do(read, "/other", 1, 0)
	current = nil
	do(read, e.ContainerPath, 1, 0)
	current = policy.DeepCopy()
	current.UID = "replacement"
	do(read, e.ContainerPath, 1, 0)
}
