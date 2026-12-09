package nodefile

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"fugue/internal/testkit"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type filePolicyGetFunc func(context.Context, string, metav1.GetOptions) (*corev1.ConfigMap, error)

func (f filePolicyGetFunc) Get(ctx context.Context, name string, opts metav1.GetOptions) (*corev1.ConfigMap, error) {
	return f(ctx, name, opts)
}

func TestExactCSIVolumeEnrollmentFencesReplacementAndReadsWithdrawal(t *testing.T) {
	e, _, _, _ := nodeFileVolumeFixture()
	encoded, err := json.Marshal(csiEnrollmentDocument{Schema: csiEnrollmentVersion, Claim: "claim", Volume: e})
	testkit.NoErr(t, err)
	policy := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "control", Name: "file-volume", UID: "original", ResourceVersion: "12"},
		Data:       map[string]string{csiEnrollmentDataKey: string(encoded)},
	}
	current := policy.DeepCopy()
	var getErr error
	calls := 0
	source := ExactCSIVolumeEnrollment{
		Namespace: policy.Namespace, Name: policy.Name, UID: policy.UID,
		Policies: filePolicyGetFunc(func(ctx context.Context, name string, opts metav1.GetOptions) (*corev1.ConfigMap, error) {
			calls++
			if _, ok := ctx.Deadline(); !ok || name != policy.Name || opts != (metav1.GetOptions{}) {
				t.Fatal("did not read the exact current policy within a bounded deadline")
			}
			return current, getErr
		}),
	}
	if live, claim, err := source.CurrentNodeFileVolume(t.Context(), e.Target, e.MountID); err != nil || live != e || claim != "claim" {
		t.Fatalf("exact policy did not resolve: %v", err)
	}
	deny := func(target Target, mount string) {
		t.Helper()
		if live, claim, err := source.CurrentNodeFileVolume(t.Context(), target, mount); !errors.Is(err, ErrUnauthorized) ||
			live != (VolumeEnrollment{}) || claim != "" {
			t.Fatalf("invalid policy returned enrollment: %v", err)
		}
	}
	for _, tc := range []struct {
		name   string
		change func(*corev1.ConfigMap)
	}{
		{"recreated object", func(p *corev1.ConfigMap) { p.UID += "-new" }},
		{"foreign namespace", func(p *corev1.ConfigMap) { p.Namespace = "tenant" }},
		{"deleting", func(p *corev1.ConfigMap) { p.DeletionTimestamp = new(metav1.Time) }},
		{"owned by another object", func(p *corev1.ConfigMap) { p.OwnerReferences = []metav1.OwnerReference{{UID: "other"}} }},
		{"withdrawn", func(p *corev1.ConfigMap) { p.Data = nil }},
		{"duplicate key", func(p *corev1.ConfigMap) {
			p.Data[csiEnrollmentDataKey] = strings.Replace(p.Data[csiEnrollmentDataKey], `"claim":"claim"`, `"claim":"other","claim":"claim"`, 1)
		}},
		{"oversized", func(p *corev1.ConfigMap) { p.Data[csiEnrollmentDataKey] = strings.Repeat("x", maxCSIEnrollmentSize+1) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current = policy.DeepCopy()
			current.ResourceVersion = "13"
			tc.change(current)
			deny(e.Target, e.MountID)
		})
	}
	current = policy.DeepCopy()
	other := e.Target
	other.PodUID = "replacement-pod"
	deny(other, e.MountID)
	deny(e.Target, "other-mount")
	getErr = errors.New("control API unavailable")
	deny(e.Target, e.MountID)
	testkit.Requiref(t, calls == 11, "expected each authorization to re-read policy, got %d GETs", calls)
}
