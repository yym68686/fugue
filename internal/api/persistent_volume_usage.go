package api

import (
	"context"
	"net/http"
	"strings"
	"time"

	"fugue/internal/api/internal/volumeusage"
)

const persistentVolumeDirectoryCommandTimeout = 2 * time.Minute

type persistentVolumeUsageSource struct {
	server *Server
	client *clusterNodeClient
}

func (a persistentVolumeUsageSource) ListVolumes(ctx context.Context) ([]volumeusage.Volume, error) {
	var response struct {
		Items []volumeusage.Volume `json:"items"`
	}
	if err := a.client.doJSON(ctx, http.MethodGet, "/api/v1/persistentvolumes", &response); err != nil {
		return nil, err
	}
	return response.Items, nil
}

func (a persistentVolumeUsageSource) Close() { a.client.closeIdleConnections() }

func (s *Server) loadPersistentVolumeUsagePolicies(ctx context.Context, snapshots []clusterNodeSnapshot) (volumeusage.Policies, error) {
	open := func() (volumeusage.Source, error) {
		clientFactory := s.newClusterNodeClient
		if clientFactory == nil {
			clientFactory = newClusterNodeClient
		}
		client, err := clientFactory()
		if err != nil {
			return nil, err
		}
		return persistentVolumeUsageSource{server: s, client: client}, nil
	}
	var logf volumeusage.LogFunc
	if s.log != nil {
		logf = s.log.Printf
	}
	return s.persistentVolumeUsage.Load(ctx, collectObservedPersistentVolumeClaims(snapshots), open, logf)
}

func collectObservedPersistentVolumeClaims(snapshots []clusterNodeSnapshot) volumeusage.ObservedClaims {
	var observed volumeusage.ObservedClaims
	for _, snapshot := range snapshots {
		if snapshot.summary == nil || len(snapshot.summary.Pods) == 0 || len(snapshot.pods) == 0 {
			continue
		}
		managedPods := make(map[string]struct{}, len(snapshot.pods))
		for _, pod := range snapshot.pods {
			key := clusterNamespacedResourceKey(pod.Metadata.Namespace, pod.Metadata.Name)
			if key != "" {
				managedPods[key] = struct{}{}
			}
		}
		nodeName := strings.TrimSpace(snapshot.node.Name)
		for _, pod := range snapshot.summary.Pods {
			podKey := clusterNamespacedResourceKey(pod.PodRef.Namespace, pod.PodRef.Name)
			if _, ok := managedPods[podKey]; !ok {
				continue
			}
			for _, volume := range pod.Volumes {
				if volume.PVCRef == nil {
					continue
				}
				namespace := strings.TrimSpace(volume.PVCRef.Namespace)
				if namespace == "" {
					namespace = strings.TrimSpace(pod.PodRef.Namespace)
				}
				observed.Add(namespace, volume.PVCRef.Name, nodeName)
			}
		}
	}
	return observed
}

func (a persistentVolumeUsageSource) RunDirectoryProbe(ctx context.Context, nodeName, script string) ([]byte, error) {
	janitorNamespace, janitorPod, err := a.server.findNodeJanitorPod(ctx, a.client, nodeName)
	if err != nil {
		return nil, err
	}
	if script == "" {
		return nil, nil
	}
	runtimeRunner := a.server.filesystemExecRunner
	if runtimeRunner == nil {
		runtimeRunner = kubeFilesystemExecRunner{}
	}
	commandCtx, cancel := context.WithTimeout(ctx, persistentVolumeDirectoryCommandTimeout)
	defer cancel()
	output, _, err := runClusterExecWithRetries(
		commandCtx,
		runtimeRunner,
		janitorNamespace,
		janitorPod,
		clusterNodeJanitorContainer,
		[]string{"/bin/bash", "-lc", script},
		2,
		250*time.Millisecond,
		persistentVolumeDirectoryCommandTimeout,
	)
	if err != nil {
		return nil, err
	}
	return output, nil
}
