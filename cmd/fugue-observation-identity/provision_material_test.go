package main

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	kubetesting "k8s.io/client-go/testing"
)

func materialFixture(t *testing.T) (*fake.Clientset, materialDeclaration, time.Time) {
	t.Helper()
	spec := materialDeclaration{"r37", "77d21120-cb9d-4201-8fb1-d5db63fa165b", "aaa78b12-ab43-418c-8888-a5be896a63ad"}
	objects := []runtime.Object{}
	for _, item := range [][2]string{{"kube-system", spec.clusterUID}, {materialNamespace, spec.namespaceUID}} {
		objects = append(objects, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: item[0], UID: types.UID(item[1])},
			Status: corev1.NamespaceStatus{Phase: corev1.NamespaceActive}})
	}
	kube := fake.NewSimpleClientset(objects...)
	kube.PrependReactor("create", "*", func(a kubetesting.Action) (bool, runtime.Object, error) {
		// The in-memory test store does not assign server-generated UIDs.
		a.(kubetesting.CreateAction).GetObject().(metav1.Object).SetUID("fixture-object-uid")
		return false, nil, nil
	})
	return kube, spec, time.Now().UTC().Truncate(time.Second)
}

func TestProvisionMaterialReusesSecretAfterPartialRelease(t *testing.T) {
	kube, spec, now := materialFixture(t)
	ctx := t.Context()
	name := materialComponent + "-" + spec.version
	core := kube.CoreV1()
	reportsPrivateErr := true
	kube.PrependReactor("create", "configmaps", func(a kubetesting.Action) (bool, runtime.Object, error) {
		if reportsPrivateErr {
			return true, nil, errors.New("private Kubernetes response details")
		}
		return false, nil, nil
	})
	if err := provisionMaterial(ctx, core, spec, now, false); err != nil {
		t.Fatal(err)
	}
	for _, action := range kube.Actions() {
		if action.GetVerb() != "get" {
			t.Fatal("preflight changed Kubernetes state")
		}
	}
	if err := provisionMaterial(ctx, core, spec, now, true); err != errMaterial {
		t.Fatal("expected redacted error when the public trust could not be created")
	}
	secret := func() *corev1.Secret {
		t.Helper()
		s, err := core.Secrets(materialNamespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil || s.Immutable == nil || !*s.Immutable || s.Type != corev1.SecretTypeOpaque || !validMaterial(s.Data, now) {
			t.Fatal("the expected immutable Secret was not provisioned")
		}
		return s
	}
	before := secret()
	reportsPrivateErr = false
	for range 2 {
		if err := provisionMaterial(ctx, core, spec, now.Add(time.Second), true); err != nil {
			t.Fatal(err)
		}
	}
	after := secret()
	if after.UID != before.UID || !bytes.Equal(before.Data["diagnostic-ca.key"], after.Data["diagnostic-ca.key"]) ||
		!bytes.Equal(before.Data["issuer-tls.key"], after.Data["issuer-tls.key"]) {
		t.Fatal("retry replaced the original runtime keys")
	}
	trust, err := core.ConfigMaps(materialNamespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil || trust.Immutable == nil || !*trust.Immutable || len(trust.BinaryData) != 0 || len(trust.Data) != 2 {
		t.Fatal("public trust does not match its immutable projection")
	}
	for k, v := range trust.Data {
		if v != string(before.Data[k]) || !strings.HasPrefix(v, "-----BEGIN CERTIFICATE-----") {
			t.Fatal("non-public material escaped the Secret")
		}
	}
	for _, action := range kube.Actions() {
		if action.GetVerb() != "get" && action.GetVerb() != "create" {
			t.Fatal("an existing trust object was mutated")
		}
	}
}

func TestProvisionMaterialStopsBeforeWrongClusterOrOrphanedTrust(t *testing.T) {
	kube, spec, now := materialFixture(t)
	core := kube.CoreV1()
	bad := spec
	bad.clusterUID, bad.namespaceUID = spec.namespaceUID, spec.clusterUID
	if err := provisionMaterial(t.Context(), core, bad, now, true); err != errMaterial || len(kube.Actions()) != 1 {
		t.Fatal("a declaration for another cluster accessed material")
	}
	name := materialComponent + "-" + spec.version
	if _, err := core.ConfigMaps(materialNamespace).Create(t.Context(), &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: materialNamespace},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal("fixture setup failed")
	}
	kube.ClearActions()
	if err := provisionMaterial(t.Context(), core, spec, now, true); err != errMaterial {
		t.Fatal("replaced trust under an existing name")
	}
	for _, action := range kube.Actions() {
		if action.GetVerb() != "get" {
			t.Fatal("refusing an orphaned ConfigMap must not create a new private key")
		}
	}
}

func TestProvisionMaterialRejectsChangedOrExpiringObjects(t *testing.T) {
	for _, test := range []struct {
		name     string
		resource string
		change   func(runtime.Object)
		elapsed  time.Duration
	}{
		{"mutable Secret", "secrets", func(o runtime.Object) { o.(*corev1.Secret).Immutable = nil }, 0},
		{"mismatched signer", "secrets", func(o runtime.Object) {
			d := o.(*corev1.Secret).Data
			d["diagnostic-ca.key"] = d["issuer-tls.key"]
		}, 0},
		{"mismatched public root", "configmaps", func(o runtime.Object) {
			d := o.(*corev1.ConfigMap).Data
			d["diagnostic-ca.crt"] = d["issuer-tls-ca.crt"]
		}, 0},
		{"nearly expired material", "secrets", func(runtime.Object) {}, materialLifetime - materialMinUsable + time.Second},
	} {
		t.Run(test.name, func(t *testing.T) {
			kube, spec, now := materialFixture(t)
			core := kube.CoreV1()
			ctx := t.Context()
			if err := provisionMaterial(ctx, core, spec, now, true); err != nil {
				t.Fatal(err)
			}
			kube.PrependReactor("get", test.resource, func(a kubetesting.Action) (bool, runtime.Object, error) {
				object, err := kube.Tracker().Get(a.GetResource(), a.GetNamespace(), a.(kubetesting.GetAction).GetName())
				if err == nil {
					test.change(object)
				}
				return true, object, err
			})
			kube.ClearActions()
			if err := provisionMaterial(ctx, core, spec, now.Add(test.elapsed), true); err != errMaterial {
				t.Fatal("accepted altered or expiring key material")
			}
			for _, action := range kube.Actions() {
				if action.GetVerb() != "get" {
					t.Fatal("attempted to change a previously installed identity")
				}
			}
		})
	}
}
