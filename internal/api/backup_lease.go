package api

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"fugue/internal/backupworker"
	"fugue/internal/kubelease"
	"fugue/internal/model"

	coordinationv1 "k8s.io/api/coordination/v1"
)

type controlPlaneBackupCoordinationLease = backupworker.CoordinationLease

type controlPlaneBackupCoordinationLeaseFactory func(runID string) (controlPlaneBackupCoordinationLease, error)

func (s *Server) newKubernetesControlPlaneBackupCoordinationLease(runID string) (controlPlaneBackupCoordinationLease, error) {
	if s == nil {
		return nil, fmt.Errorf("control-plane backup coordination is not configured")
	}
	var getRun func(string) (model.BackupRun, error)
	if s.store != nil {
		getRun = func(id string) (model.BackupRun, error) {
			return s.store.GetBackupRun(id, "", true)
		}
	}
	return s.backupCoordination.NewLease(runID, func() (kubelease.Client, func(), error) {
		clientFactory := s.newClusterNodeClient
		if clientFactory == nil {
			clientFactory = newClusterNodeClient
		}
		client, err := clientFactory()
		if err != nil {
			return nil, nil, err
		}
		return clusterNodeCoordinationLeaseClient{client: client}, client.closeIdleConnections, nil
	}, getRun)
}

type clusterNodeCoordinationLeaseClient struct {
	client *clusterNodeClient
}

func (c clusterNodeCoordinationLeaseClient) Get(ctx context.Context, namespace, name string) (coordinationv1.Lease, bool, error) {
	var lease coordinationv1.Lease
	err := c.client.doJSON(ctx, http.MethodGet, coordinationLeaseAPIPath(namespace, name), &lease)
	if err != nil {
		if kubernetesRequestHasStatus(err, http.StatusNotFound) {
			return coordinationv1.Lease{}, false, nil
		}
		return coordinationv1.Lease{}, false, err
	}
	return lease, true, nil
}

func (c clusterNodeCoordinationLeaseClient) Create(ctx context.Context, namespace string, lease coordinationv1.Lease) error {
	apiPath := "/apis/coordination.k8s.io/v1/namespaces/" + url.PathEscape(strings.TrimSpace(namespace)) + "/leases"
	err := c.client.doJSONWithBody(ctx, http.MethodPost, apiPath, lease, nil)
	return normalizeCoordinationLeaseWriteError(err)
}

func (c clusterNodeCoordinationLeaseClient) Update(ctx context.Context, namespace string, lease coordinationv1.Lease) error {
	err := c.client.doJSONWithBody(ctx, http.MethodPut, coordinationLeaseAPIPath(namespace, lease.Name), lease, nil)
	return normalizeCoordinationLeaseWriteError(err)
}

func coordinationLeaseAPIPath(namespace, name string) string {
	return "/apis/coordination.k8s.io/v1/namespaces/" + url.PathEscape(strings.TrimSpace(namespace)) + "/leases/" + url.PathEscape(strings.TrimSpace(name))
}

func normalizeCoordinationLeaseWriteError(err error) error {
	if err == nil {
		return nil
	}
	if kubernetesRequestHasStatus(err, http.StatusConflict) {
		return kubelease.ErrConflict
	}
	if kubernetesRequestHasStatus(err, http.StatusNotFound) {
		return kubelease.ErrNotFound
	}
	return err
}

func kubernetesRequestHasStatus(err error, status int) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), fmt.Sprintf("status=%d", status))
}
