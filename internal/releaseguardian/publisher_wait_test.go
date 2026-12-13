package releaseguardian

import (
	"context"
	"errors"
	"fugue/internal/declarativerelease"
	"fugue/internal/testkit"
	"io"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kubernetesfake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"net/url"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestWaitForTerminalSurvivesTransportLossAfterPublication(t *testing.T) {
	key := Key{Component: "api", Group: "global"}
	expected := DesiredRelease{APIVersion: APIVersion, Kind: DesiredReleaseKind, Component: key.Component, Group: key.Group, RecordDigest: testDigest, Generation: 2}
	now := time.Now().UTC()
	status, err := (ReleaseStatus{Component: key.Component, Group: key.Group, State: StateStable, CurrentRecordDigest: testDigest, TargetRecordDigest: testDigest, LastSuccessfulLKG: testDigest, Health: testHealth(HealthHealthy, HealthHealthy, HealthHealthy, now), Reason: "healthy", ObservedAt: now.Format(time.RFC3339Nano)}).Seal()
	mustNoErr(t, err)
	raw, err := declarativerelease.CanonicalJSON(status)
	mustNoErr(t, err)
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
			client := kubernetesfake.NewSimpleClientset(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: statusName(key), Namespace: "system"}, Data: map[string]string{"status.json": string(raw)}})
			reads := 0
			client.PrependReactor("get", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
				reads++
				return reads == 1, nil, tc.err
			})
			store, err := NewKubeStore(client, []TargetConfig{{Key: key, Namespace: "system", MonitorComponent: key.Component, DependencyService: "dependency"}})
			mustNoErr(t, err)
			store.now = func() time.Time { return now }
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			got, err := store.WaitForTerminal(ctx, key, expected, time.Second)
			testkit.Requiref(t, !(reads != tc.want || tc.want == 2 && (err != nil || got.StatusDigest != status.StatusDigest) || tc.want == 1 && !apierrors.IsForbidden(err)), "reads=%d, status=%s, err=%v", reads, got.State, err)
			for _, action := range client.Actions() {
				testkit.Requiref(t, action.GetVerb() == "get", "terminal observation modified cluster: %v", action)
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
			initial := ReleaseStatus{Component: key.Component, Group: key.Group, State: StateRecoveryRequired, CurrentRecordDigest: testDigest, TargetRecordDigest: testDigest, LastSuccessfulLKG: testDigest, Health: testHealth(HealthDegraded, HealthHealthy, HealthUnknown, now), Reason: "health evidence is incomplete", ObservedAt: now.Format(time.RFC3339Nano)}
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
			mustNoErr(t, err)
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
				testkit.Require(t, !(err != nil || result.State != StateStable || reads != 2), "committed target did not wait for healthy evidence", result, err, reads)
			case "still degraded at deadline":
				testkit.Require(t, errors.Is(err, context.DeadlineExceeded), "unhealthy committed target was treated as success", err)
			default:
				testkit.Require(t, !(err == nil || !strings.Contains(err.Error(), "Guardian release ended in recovery_required") || reads != 1), "uncommitted recovery stopped failing immediately", err, reads)
			}
		})
	}
}

func TestFailedCandidateSurvivesServingHealthRefresh(t *testing.T) {
	now := time.Now().UTC()
	key := Key{Component: "api", Group: "global"}
	record, err := NewReleaseRecord(key, testSHA, testDigest, testDigest, otherDigest, testDigest)
	mustNoErr(t, err)
	candidate := DesiredRelease{APIVersion: APIVersion, Kind: DesiredReleaseKind, Component: key.Component, Group: key.Group, RecordDigest: record.RecordDigest, Generation: 4}
	restored := candidate
	restored.Generation++
	restored.RecordDigest = record.LKGRecordDigest
	desiredRaw, _ := declarativerelease.CanonicalJSON(restored)
	recordRaw, _ := declarativerelease.CanonicalJSON(record)
	immutable := true
	client := kubernetesfake.NewSimpleClientset(
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: desiredName(key), Namespace: "system"}, Data: map[string]string{"desired.json": string(desiredRaw)}},
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: releaseRecordName(key, record.RecordDigest), Namespace: "system"}, Immutable: &immutable, Data: map[string]string{"guardian-record.json": string(recordRaw)}})
	store, err := NewKubeStore(client, []TargetConfig{{Key: key, Namespace: "system", MonitorComponent: key.Component, DependencyService: "dependency"}})
	mustNoErr(t, err)
	store.now = func() time.Time { return now }
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	status := ReleaseStatus{Component: key.Component, Group: key.Group, State: StateLKGStable, CurrentRecordDigest: otherDigest, TargetRecordDigest: otherDigest, LastSuccessfulLKG: otherDigest, Health: testHealth(HealthHealthy, HealthHealthy, HealthHealthy, now), Reason: "inactive candidate not ready", RolloutReceiptDigest: testDigest, ObservedAt: now.Format(time.RFC3339Nano)}
	sealed, err := status.Seal()
	mustNoErr(t, err)
	mustNoErr(t, store.UpdateStatus(ctx, Snapshot{Key: key, Desired: candidate, Record: record}, sealed))
	status.State, status.Reason, status.RolloutReceiptDigest = StateStable, "healthy LKG", ""
	sealed, err = status.Seal()
	mustNoErr(t, err)
	mustNoErr(t, store.UpdateStatus(ctx, Snapshot{Key: key, Desired: restored}, sealed))
	observed, err := store.WaitForTerminal(ctx, key, candidate, time.Second)
	if observed.State != StateStable || err == nil || !strings.Contains(err.Error(), "inactive candidate not ready") || !strings.Contains(err.Error(), testDigest) {
		t.Fatalf("lost failed candidate or damaged serving status: %+v %v", observed, err)
	}
	restored.Generation++
	mustNoErr(t, store.UpdateStatus(ctx, Snapshot{Key: key, Desired: restored}, sealed))
	snapshot, err := client.CoreV1().ConfigMaps("system").Get(ctx, statusName(key), metav1.GetOptions{})
	mustNoErr(t, err)
	if snapshot.Data["failed-candidate.json"] != "" {
		t.Fatal("stale candidate crossed a generation")
	}
}

func TestWaitForTerminalRecognizesLKGAfterRollbackReceiptIsReplaced(t *testing.T) {
	for _, scenario := range []string{"stable LKG", "rollback LKG", "later generation", "different LKG", "mutable candidate", "missing candidate"} {
		t.Run(scenario, func(t *testing.T) {
			now := time.Now().UTC()
			key := Key{Component: "api", Group: "global"}
			record, err := NewReleaseRecord(key, testSHA, testDigest, testDigest, otherDigest, testDigest)
			mustNoErr(t, err)
			expected := DesiredRelease{APIVersion: APIVersion, Kind: DesiredReleaseKind, Component: key.Component, Group: key.Group, RecordDigest: record.RecordDigest, Generation: 4}
			desired := expected
			desired.Generation, desired.RecordDigest = 5, otherDigest
			status := ReleaseStatus{Component: key.Component, Group: key.Group, State: StateStable, CurrentRecordDigest: otherDigest, TargetRecordDigest: otherDigest, LastSuccessfulLKG: otherDigest, Health: testHealth(HealthHealthy, HealthHealthy, HealthHealthy, now), Reason: "healthy LKG", ObservedAt: now.Format(time.RFC3339Nano)}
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
			mustNoErr(t, err)
			statusRaw, _ := declarativerelease.CanonicalJSON(sealed)
			desiredRaw, _ := declarativerelease.CanonicalJSON(desired)
			recordRaw, _ := declarativerelease.CanonicalJSON(record)
			objects := []runtime.Object{&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: statusName(key), Namespace: "system"}, Data: map[string]string{"status.json": string(statusRaw)}}, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: desiredName(key), Namespace: "system"}, Data: map[string]string{"desired.json": string(desiredRaw)}}}
			if scenario != "missing candidate" {
				objects = append(objects, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: releaseRecordName(key, record.RecordDigest), Namespace: "system"}, Immutable: &immutable, Data: map[string]string{"guardian-record.json": string(recordRaw)}})
			}
			client := kubernetesfake.NewSimpleClientset(objects...)
			store, err := NewKubeStore(client, []TargetConfig{{Key: key, Namespace: "system", MonitorComponent: key.Component, DependencyService: "dependency"}})
			mustNoErr(t, err)
			store.now = func() time.Time { return now }
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			_, err = store.WaitForTerminal(ctx, key, expected, time.Second)
			if scenario == "stable LKG" || scenario == "rollback LKG" {
				testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "Guardian release restored its LKG")), "proven rollback was lost after status replacement: %v", err)
			} else if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("unproven rollback was attributed to candidate: %v", err)
			}
			for _, action := range client.Actions() {
				testkit.Requiref(t, action.GetVerb() == "get", "terminal observation modified cluster: %v", action)
			}
		})
	}
}
