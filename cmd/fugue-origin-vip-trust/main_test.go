package main

import (
	"context"
	"testing"
	"time"

	"fugue/internal/testkit"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stest "k8s.io/client-go/testing"
)

func TestDedicatedAuthorityTrust(t *testing.T) {
	host := "edge-control-test.fugue-system.svc"
	now := time.Now()
	data, err := createTLS(host, now)
	testkit.Require(t, !(err != nil || !verifyTLS(data, host, now)), "generated material not accepted", err)
	testkit.Require(t, !(verifyTLS(data, "edge-control-other.fugue-system.svc", now) ||
		verifyTLS(data, host, now.Add(trustValidity))), "wrong identity or expired trust accepted")
	other, err := createTLS(host, now)
	testkit.NoErr(t, err)
	data["tls.key"] = other["tls.key"]
	testkit.Require(t, !verifyTLS(data, host, now), "wrong key accepted")
}

func TestDeclarationAcceptsExactCellAuthorityScopes(t *testing.T) {
	d := declaration{"fugue.origin-vip-trust/v1", "11111111-1111-1111-1111-111111111111",
		"22222222-2222-2222-2222-222222222222", "r1", []authority{{"edge-control-test", "33333333-3333-3333-3333-333333333333", "10.43.1.1", "cell-test"}}}
	testkit.Require(t, d.valid(), "an exact cell authority must be accepted")
	d.Authorities[0].GroupID = "test"
	testkit.Require(t, !d.valid(), "an unscoped authority must be rejected")
}

func TestProvisionPreservesImmutableTrust(t *testing.T) {
	d := declaration{"fugue.origin-vip-trust/v1", "11111111-1111-1111-1111-111111111111",
		"22222222-2222-2222-2222-222222222222", "r1", []authority{{"edge-control-test", "33333333-3333-3333-3333-333333333333", "10.43.1.1", "edge-group-test"}}}
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: d.Authorities[0].Name, Namespace: namespace, UID: types.UID(d.Authorities[0].UID)},
		Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeClusterIP, ClusterIP: d.Authorities[0].ClusterIP,
			Selector: map[string]string{"app.kubernetes.io/component": "edge-control", "app.kubernetes.io/name": "fugue-edge-control",
				"app.kubernetes.io/instance": d.Authorities[0].Name, "fugue.io/edge-group-id": d.Authorities[0].GroupID}}}
	f := fake.NewSimpleClientset(svc,
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "kube-system", UID: types.UID(d.ClusterUID)}, Status: corev1.NamespaceStatus{Phase: corev1.NamespaceActive}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace, UID: types.UID(d.NamespaceUID)}, Status: corev1.NamespaceStatus{Phase: corev1.NamespaceActive}})
	f.PrependReactor("create", "*", func(action k8stest.Action) (bool, runtime.Object, error) {
		obj, err := meta.Accessor(action.(k8stest.CreateAction).GetObject())
		if err != nil {
			return true, nil, err
		}
		obj.SetUID(types.UID(obj.GetName()))
		return false, nil, nil
	})
	ctx := context.Background()
	now := time.Now()
	name := svc.Name + "-worker-tls-r1"
	testkit.NoErr(t, provision(ctx, f.CoreV1(), d, now, false))
	if _, err := f.CoreV1().Secrets(namespace).Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatal("preflight created a secret")
	}
	for _, apply := range []bool{true, true, false} {
		testkit.NoErr(t, provision(ctx, f.CoreV1(), d, now, apply))
	}
	cm, err := f.CoreV1().ConfigMaps(namespace).Get(ctx, name, metav1.GetOptions{})
	testkit.NoErr(t, err)
	replaced := svc.DeepCopy()
	replaced.UID = "44444444-4444-4444-4444-444444444444"
	if _, err := f.CoreV1().Services(namespace).Update(ctx, replaced, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	d.Authorities[0].UID = string(replaced.UID)
	if err := provision(ctx, f.CoreV1(), d, now, true); err == nil {
		t.Fatal("a replacement Service reused an existing trust generation")
	}
	if _, err := f.CoreV1().Services(namespace).Update(ctx, svc, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	d.Authorities[0].UID = string(svc.UID)
	testkit.NoErr(t, f.CoreV1().Secrets(namespace).Delete(ctx, name, metav1.DeleteOptions{}))
	if err := provision(ctx, f.CoreV1(), d, now, true); err == nil {
		t.Fatal("replacement TLS key allowed beneath published trust")
	}
	if _, err := f.CoreV1().Secrets(namespace).Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatal("a different TLS key was written under the same generation")
	}
	// Recreate only a new generation, then validate that mismatched public
	// material is rejected even if metadata matches.
	d.Generation = "r2"
	testkit.NoErr(t, provision(ctx, f.CoreV1(), d, now, true))
	cm, err = f.CoreV1().ConfigMaps(namespace).Get(ctx, svc.Name+"-worker-tls-r2", metav1.GetOptions{})
	testkit.NoErr(t, err)
	cm.Data["ca.crt"] = "different trust"
	if _, err := f.CoreV1().ConfigMaps(namespace).Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := provision(ctx, f.CoreV1(), d, now, true); err == nil {
		t.Fatal("inconsistent generation accepted")
	}
}
