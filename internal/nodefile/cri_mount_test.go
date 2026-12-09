package nodefile

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"fugue/internal/testkit"
	"google.golang.org/grpc"
	cri "k8s.io/cri-api/pkg/apis/runtime/v1"
)

type containerStatusFunc func(context.Context, *cri.ContainerStatusRequest) (*cri.ContainerStatusResponse, error)

func (f containerStatusFunc) ContainerStatus(ctx context.Context, req *cri.ContainerStatusRequest, _ ...grpc.CallOption) (*cri.ContainerStatusResponse, error) {
	return f(ctx, req)
}

func TestObserveCRIMountRejectsUnprovenRuntimeMount(t *testing.T) {
	id := strings.Repeat("a", 64)
	admission := VolumeAdmission{
		Target: Target{TenantID: "tenant", AppID: "app", Node: "node", Namespace: "ns",
			PodUID: "pod-uid", ContainerID: "containerd://" + id, ContainerName: "app"},
		MountID: "business-data", PodName: "pod", VolumeID: "bound-pv-uid", ContainerPath: "/data",
		VolumeName: "bound-pv", CSIDriver: "volume.example", VolumeHandle: "fixture/handle",
	}
	for _, tc := range []struct {
		name   string
		change func(*cri.ContainerStatus)
	}{
		{name: "exact"},
		{name: "replaced container", change: func(s *cri.ContainerStatus) { s.Id = strings.Repeat("b", 64) }},
		{name: "replaced pod", change: func(s *cri.ContainerStatus) { s.Labels["io.kubernetes.pod.uid"] = "other" }},
		{name: "other namespace", change: func(s *cri.ContainerStatus) { s.Labels["io.kubernetes.pod.namespace"] = "other" }},
		{name: "other pod", change: func(s *cri.ContainerStatus) { s.Labels["io.kubernetes.pod.name"] = "other" }},
		{name: "other container", change: func(s *cri.ContainerStatus) { s.Metadata.Name = "other" }},
		{name: "stopped", change: func(s *cri.ContainerStatus) { s.State = cri.ContainerState_CONTAINER_EXITED }},
		{name: "read-only mismatch", change: func(s *cri.ContainerStatus) { s.Mounts[0].Readonly = true }},
		{name: "unexpected propagation", change: func(s *cri.ContainerStatus) { s.Mounts[0].Propagation = cri.MountPropagation_PROPAGATION_BIDIRECTIONAL }},
		{name: "mapped IDs", change: func(s *cri.ContainerStatus) { s.Mounts[0].UidMappings = []*cri.IDMapping{{Length: 1}} }},
		{name: "image mount", change: func(s *cri.ContainerStatus) { s.Mounts[0].Image = &cri.ImageSpec{Image: "fixture"} }},
		{name: "unclean source", change: func(s *cri.ContainerStatus) { s.Mounts[0].HostPath = "/volume/../other" }},
		{name: "root source", change: func(s *cri.ContainerStatus) { s.Mounts[0].HostPath = "/" }},
		{name: "duplicate destination", change: func(s *cri.ContainerStatus) { s.Mounts = append(s.Mounts, s.Mounts[0]) }},
		{name: "ambiguous namespace path", change: func(s *cri.ContainerStatus) { s.Mounts[1].ContainerPath = "/data/../other" }},
		{name: "nested destination", change: func(s *cri.ContainerStatus) {
			s.Mounts = append(s.Mounts, &cri.Mount{ContainerPath: "/data/nested", HostPath: "/other"})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status := &cri.ContainerStatus{Id: id, State: cri.ContainerState_CONTAINER_RUNNING,
				Metadata: &cri.ContainerMetadata{Name: "app"},
				Labels: map[string]string{"io.kubernetes.pod.uid": "pod-uid",
					"io.kubernetes.pod.namespace": "ns", "io.kubernetes.pod.name": "pod"},
				Mounts: []*cri.Mount{
					{ContainerPath: "/data", HostPath: "/volumes/data"},
					{ContainerPath: "/data-sibling", HostPath: "/volumes/sibling"},
				},
			}
			if tc.change != nil {
				tc.change(status)
			}
			runtime := containerStatusFunc(func(ctx context.Context, req *cri.ContainerStatusRequest) (*cri.ContainerStatusResponse, error) {
				deadline, ok := ctx.Deadline()
				testkit.Require(t, !(!ok || time.Until(deadline) > criStatusTimeout || req.ContainerId != id || req.Verbose), "expected a bounded, exact CRI status call")
				return &cri.ContainerStatusResponse{Status: status}, nil
			})
			witness, err := ObserveCRIMount(t.Context(), runtime, admission)
			if tc.change == nil {
				testkit.Requiref(t, !(err != nil || witness.VolumeAdmission != admission || witness.RuntimeSource != "/volumes/data"), "expected the exact mount witness: %+v, %v", witness, err)
			} else if !errors.Is(err, ErrUnauthorized) || witness != (CRIMountWitness{}) {
				t.Fatalf("unexpected evidence returned for a mismatched mount: %+v, %v", witness, err)
			}
		})
	}

	t.Run("runtime unavailable or empty", func(t *testing.T) {
		for _, runtimeErr := range []error{errors.New("unavailable"), nil} {
			runtime := containerStatusFunc(func(context.Context, *cri.ContainerStatusRequest) (*cri.ContainerStatusResponse, error) {
				return nil, runtimeErr
			})
			if _, err := ObserveCRIMount(t.Context(), runtime, admission); !errors.Is(err, ErrUnauthorized) {
				t.Fatal("missing live evidence must fail closed", err)
			}
		}
	})
}
