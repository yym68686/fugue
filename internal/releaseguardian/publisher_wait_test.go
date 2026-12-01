package releaseguardian

import (
	"context"
	"errors"
	"io"
	"net/url"
	"strings"
	"syscall"
	"testing"
	"time"

	"fugue/internal/declarativerelease"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kubernetesfake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

func TestWaitForTerminalSurvivesTransportLossAfterPublication(t *testing.T) {
	key := Key{Component: "api", Group: "global"}
	expected := DesiredRelease{APIVersion: APIVersion, Kind: DesiredReleaseKind, Component: key.Component, Group: key.Group, RecordDigest: testDigest, Generation: 2}
	now := time.Now().UTC()
	status, err := (ReleaseStatus{Component: key.Component, Group: key.Group, State: StateStable,
		CurrentRecordDigest: testDigest, TargetRecordDigest: testDigest, LastSuccessfulLKG: testDigest,
		Health: testHealth(HealthHealthy, HealthHealthy, HealthHealthy, now), Reason: "healthy", ObservedAt: now.Format(time.RFC3339Nano)}).Seal()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := declarativerelease.CanonicalJSON(status)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		err  error
		want int
	}{
		{"connection refused", &url.Error{Op: "Get", Err: syscall.ECONNREFUSED}, 2},
		{"unexpected EOF", &url.Error{Op: "Get", Err: io.ErrUnexpectedEOF}, 2},
		{"forbidden", apierrors.NewForbidden(corev1.Resource("configmaps"), statusName(key), errors.New("denied")), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := kubernetesfake.NewSimpleClientset(&corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: statusName(key), Namespace: "system"}, Data: map[string]string{"status.json": string(raw)},
			})
			reads := 0
			client.PrependReactor("get", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
				reads++
				return reads == 1, nil, tc.err
			})
			store, err := NewKubeStore(client, []TargetConfig{{Key: key, Namespace: "system", MonitorComponent: key.Component, DependencyService: "dependency"}})
			if err != nil {
				t.Fatal(err)
			}
			store.now = func() time.Time { return now }
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			got, err := store.WaitForTerminal(ctx, key, expected, time.Second)
			if reads != tc.want || tc.want == 2 && (err != nil || got.StatusDigest != status.StatusDigest) || tc.want == 1 && !apierrors.IsForbidden(err) {
				t.Fatalf("reads=%d, status=%s, err=%v", reads, got.State, err)
			}
			for _, action := range client.Actions() {
				if action.GetVerb() != "get" {
					t.Fatalf("terminal observation modified cluster: %v", action)
				}
			}
		})
	}
}

func TestWaitForTerminalCommittedTargetRequiresFreshHealthyEvidence(t *testing.T) {
	for _, scenario := range []string{"recovers", "still degraded at deadline", "candidate not committed", "previous LKG"} {
		t.Run(scenario, func(t *testing.T) {
			now := time.Now().UTC()
			key := Key{Component: "api", Group: "global"}
			expected := DesiredRelease{APIVersion: APIVersion, Kind: DesiredReleaseKind, Component: key.Component, Group: key.Group, RecordDigest: testDigest, Generation: 2}
			initial := ReleaseStatus{Component: key.Component, Group: key.Group, State: StateRecoveryRequired,
				CurrentRecordDigest: testDigest, TargetRecordDigest: testDigest, LastSuccessfulLKG: testDigest,
				Health: testHealth(HealthDegraded, HealthHealthy, HealthUnknown, now), Reason: "health evidence is incomplete", ObservedAt: now.Format(time.RFC3339Nano)}
			if scenario == "candidate not committed" {
				initial.CurrentRecordDigest = otherDigest
			}
			if scenario == "previous LKG" {
				initial.LastSuccessfulLKG = otherDigest
			}
			client := kubernetesfake.NewSimpleClientset()
			reads := 0
			client.PrependReactor("get", "configmaps", func(action clienttesting.Action) (bool, runtime.Object, error) {
				if action.(clienttesting.GetAction).GetName() != statusName(key) {
					return false, nil, nil
				}
				reads++
				value := initial
				if scenario == "recovers" && reads > 1 {
					value.State, value.Health = StateStable, testHealth(HealthHealthy, HealthHealthy, HealthHealthy, now)
				}
				sealed, err := value.Seal()
				if err != nil {
					return true, nil, err
				}
				raw, err := declarativerelease.CanonicalJSON(sealed)
				return true, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: statusName(key), Namespace: "fugue-system"}, Data: map[string]string{"status.json": string(raw)}}, err
			})
			store, err := NewKubeStore(client, []TargetConfig{{Key: key, Namespace: "fugue-system", MonitorComponent: key.Component, DependencyService: "dependency"}})
			if err != nil {
				t.Fatal(err)
			}
			store.now = func() time.Time { return now }
			limit := 3 * time.Second
			if scenario != "recovers" {
				limit = 50 * time.Millisecond
			}
			ctx, cancel := context.WithTimeout(context.Background(), limit)
			defer cancel()
			result, err := store.WaitForTerminal(ctx, key, expected, time.Second)
			switch scenario {
			case "recovers":
				if err != nil || result.State != StateStable || reads != 2 {
					t.Fatal("committed target did not wait for healthy evidence", result, err, reads)
				}
			case "still degraded at deadline":
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal("unhealthy committed target was treated as success", err)
				}
			default:
				if err == nil || !strings.Contains(err.Error(), "Guardian release ended in recovery_required") || reads != 1 {
					t.Fatal("uncommitted recovery stopped failing immediately", err, reads)
				}
			}
		})
	}
}

func TestWaitForTerminalRecognizesLKGAfterRollbackReceiptIsReplaced(t *testing.T) {
	for _, scenario := range []string{"stable LKG", "rollback LKG", "later generation", "different LKG", "mutable candidate", "missing candidate"} {
		t.Run(scenario, func(t *testing.T) {
			now := time.Now().UTC()
			key := Key{Component: "api", Group: "global"}
			record, err := NewReleaseRecord(key, testSHA, testDigest, testDigest, otherDigest, testDigest)
			if err != nil {
				t.Fatal(err)
			}
			expected := DesiredRelease{APIVersion: APIVersion, Kind: DesiredReleaseKind, Component: key.Component, Group: key.Group, RecordDigest: record.RecordDigest, Generation: 4}
			desired := expected
			desired.Generation, desired.RecordDigest = 5, otherDigest
			status := ReleaseStatus{Component: key.Component, Group: key.Group, State: StateStable,
				CurrentRecordDigest: otherDigest, TargetRecordDigest: otherDigest, LastSuccessfulLKG: otherDigest,
				Health: testHealth(HealthHealthy, HealthHealthy, HealthHealthy, now), Reason: "healthy LKG", ObservedAt: now.Format(time.RFC3339Nano)}
			immutable := true
			switch scenario {
			case "rollback LKG":
				status.State = StateLKGStable
			case "later generation":
				desired.Generation++
			case "different LKG":
				desired.RecordDigest, status.CurrentRecordDigest, status.TargetRecordDigest = testDigest, testDigest, testDigest
			case "mutable candidate":
				immutable = false
			}
			sealed, err := status.Seal()
			if err != nil {
				t.Fatal(err)
			}
			statusRaw, _ := declarativerelease.CanonicalJSON(sealed)
			desiredRaw, _ := declarativerelease.CanonicalJSON(desired)
			recordRaw, _ := declarativerelease.CanonicalJSON(record)
			objects := []runtime.Object{
				&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: statusName(key), Namespace: "system"}, Data: map[string]string{"status.json": string(statusRaw)}},
				&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: desiredName(key), Namespace: "system"}, Data: map[string]string{"desired.json": string(desiredRaw)}},
			}
			if scenario != "missing candidate" {
				objects = append(objects, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: releaseRecordName(key, record.RecordDigest), Namespace: "system"}, Immutable: &immutable, Data: map[string]string{"guardian-record.json": string(recordRaw)}})
			}
			client := kubernetesfake.NewSimpleClientset(objects...)
			store, err := NewKubeStore(client, []TargetConfig{{Key: key, Namespace: "system", MonitorComponent: key.Component, DependencyService: "dependency"}})
			if err != nil {
				t.Fatal(err)
			}
			store.now = func() time.Time { return now }
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			_, err = store.WaitForTerminal(ctx, key, expected, time.Second)
			if scenario == "stable LKG" || scenario == "rollback LKG" {
				if err == nil || !strings.Contains(err.Error(), "Guardian release restored its LKG") {
					t.Fatalf("proven rollback was lost after status replacement: %v", err)
				}
			} else if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("unproven rollback was attributed to candidate: %v", err)
			}
			for _, action := range client.Actions() {
				if action.GetVerb() != "get" {
					t.Fatalf("terminal observation modified cluster: %v", action)
				}
			}
		})
	}
}
