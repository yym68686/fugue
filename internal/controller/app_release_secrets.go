package controller

import (
	"context"
	"net/http"
	"net/url"

	"fugue/internal/controller/internal/releasesecrets"
	"fugue/internal/model"
)

func (s *Service) preserveManagedAppWorkloadSecrets(ctx context.Context, client *kubeClient, namespace string, app model.App, deployments, secrets []string, desiredObjects []map[string]any, desiredByKind map[string]map[string]struct{}) error {
	if desiredByKind["Secret"] == nil {
		desiredByKind["Secret"] = make(map[string]struct{})
	}
	path := "/api/v1/namespaces/" + url.PathEscape(namespace)
	cluster := releasesecrets.Cluster{
		GetDeployment: func(ctx context.Context, name string) (map[string]any, bool, error) {
			return client.getRawObject(ctx, deploymentAPIPath(namespace, name))
		},
		ListPods: func(ctx context.Context, selector string) ([]map[string]any, bool, error) {
			var pods kubeObjectList
			_, err := client.doJSON(ctx, http.MethodGet, path+"/pods?labelSelector="+url.QueryEscape(selector)+"&limit=500", nil, &pods)
			return pods.Items, pods.Metadata.Continue == "", err
		},
		SecretExists: func(ctx context.Context, name string) (bool, error) {
			_, found, err := client.getRawObject(ctx, path+"/secrets/"+url.PathEscape(name))
			return found, err
		},
		CreateSecret: func(ctx context.Context, object map[string]any) (int, error) {
			client.writeStats.record("create_attempted", object)
			return client.doJSON(ctx, http.MethodPost, path+"/secrets", object, nil)
		},
	}
	var readRelease releasesecrets.ReadRelease
	if s != nil && s.Store != nil {
		readRelease = func(_ context.Context, id string) (model.AppRelease, error) {
			return s.Store.GetAppRelease(app.TenantID, false, id)
		}
	}
	return releasesecrets.Preserve(ctx, cluster, readRelease, namespace, app, deployments, secrets, ownedAppSelectors(app.ID),
		desiredObjectNamesByKind(desiredObjects)["Deployment"], desiredByKind["Deployment"], desiredByKind["Secret"])
}
