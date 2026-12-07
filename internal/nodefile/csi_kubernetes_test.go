package nodefile

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	storageclient "k8s.io/client-go/kubernetes/typed/storage/v1"
	"k8s.io/client-go/rest"
)

type csiEnrollmentFunc func(context.Context, Target, string) (VolumeEnrollment, string, error)

func (f csiEnrollmentFunc) CurrentNodeFileVolume(ctx context.Context, target Target, mount string) (VolumeEnrollment, string, error) {
	return f(ctx, target, mount)
}

func TestKubernetesCSISourceRequestsOnlyCurrentEnrolledObjects(t *testing.T) {
	e, _, _, _ := nodeFileVolumeFixture()
	attachment := csiAttachmentName(VolumeAdmission{Target: e.Target, CSIDriver: e.CSIDriver, VolumeHandle: e.VolumeHandle})
	for _, scenario := range []string{"success", "stale enrollment", "unavailable attachment"} {
		t.Run(scenario, func(t *testing.T) {
			paths := map[string]string{
				"/api/v1/namespaces/ns/pods/pod":                          `{"apiVersion":"v1","kind":"Pod"}`,
				"/api/v1/namespaces/ns/persistentvolumeclaims/claim":      `{"apiVersion":"v1","kind":"PersistentVolumeClaim"}`,
				"/api/v1/persistentvolumes/volume":                        `{"apiVersion":"v1","kind":"PersistentVolume"}`,
				"/apis/storage.k8s.io/v1/csidrivers/" + e.CSIDriver:       `{"apiVersion":"storage.k8s.io/v1","kind":"CSIDriver"}`,
				"/apis/storage.k8s.io/v1/volumeattachments/" + attachment: `{"apiVersion":"storage.k8s.io/v1","kind":"VolumeAttachment"}`,
			}
			var lock sync.Mutex
			calls := make(map[string]int)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, expected := paths[r.URL.Path]
				if !expected || r.Method != "GET" || r.URL.RawQuery != "" {
					t.Errorf("unexpected Kubernetes request: %v %v", r.Method, r.URL)
					http.NotFound(w, r)
					return
				}
				lock.Lock()
				calls[r.URL.Path]++
				lock.Unlock()
				w.Header().Set("Content-Type", "application/json")
				if scenario == "unavailable attachment" && r.URL.Path == "/apis/storage.k8s.io/v1/volumeattachments/"+attachment {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				_, _ = w.Write([]byte(body))
			}))
			defer server.Close()
			config := &rest.Config{Host: server.URL}
			core, err := coreclient.NewForConfig(config)
			if err != nil {
				t.Fatal(err)
			}
			storage, err := storageclient.NewForConfig(config)
			if err != nil {
				t.Fatal(err)
			}
			lookup := csiEnrollmentFunc(func(ctx context.Context, target Target, mount string) (VolumeEnrollment, string, error) {
				if _, ok := ctx.Deadline(); !ok || target != e.Target || mount != e.MountID {
					t.Fatal("enrollment not queried for the exact bounded request")
				}
				live := e
				if scenario == "stale enrollment" {
					live.Target.PodUID = "previous-pod"
				}
				return live, "claim", nil
			})
			source := KubernetesCSIVolumeSource{Core: core, Storage: storage, Enrollment: lookup}
			observation, err := source.ObserveNodeFileVolume(t.Context(), e.Target, e.MountID)
			lock.Lock()
			defer lock.Unlock()
			if scenario == "success" {
				if err != nil || observation.Pod == nil || observation.Claim == nil || observation.Volume == nil ||
					observation.Driver == nil || observation.Attachment == nil || len(calls) != len(paths) {
					t.Fatalf("missing expected evidence: %v, calls: %v", err, calls)
				}
				for name, n := range calls {
					if n != 1 {
						t.Errorf("%s queried %d times", name, n)
					}
				}
			} else if !errors.Is(err, ErrUnauthorized) || observation != (CSILiveVolume{}) ||
				(scenario == "stale enrollment" && len(calls) != 0) {
				t.Fatalf("unverified evidence returned: %v with %v", err, calls)
			}
		})
	}
}
