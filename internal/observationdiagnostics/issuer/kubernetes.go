package issuer

import (
	"context"
	"net/http"
	"net/url"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	appsclient "k8s.io/client-go/kubernetes/typed/apps/v1"
	authclient "k8s.io/client-go/kubernetes/typed/authentication/v1"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
)

type kubeCluster struct {
	auth *authclient.AuthenticationV1Client
	core *coreclient.CoreV1Client
	apps *appsclient.AppsV1Client
}

func InCluster() (Cluster, error) {
	config, err := rest.InClusterConfig()
	if err != nil || config.TLSClientConfig.CAFile == "" {
		return nil, ErrUnavailable
	}
	return newKubeCluster(config)
}

func newKubeCluster(config *rest.Config) (Cluster, error) {
	config = rest.CopyConfig(config)
	config.Timeout, config.QPS, config.Burst = 3*time.Second, 10, 10
	config.Proxy = func(*http.Request) (*url.URL, error) { return nil, nil }
	client, err := rest.HTTPClientFor(config)
	if err != nil {
		return nil, ErrUnavailable
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	auth, err := authclient.NewForConfigAndClient(config, client)
	if err != nil {
		return nil, ErrUnavailable
	}
	core, err := coreclient.NewForConfigAndClient(config, client)
	if err != nil {
		return nil, ErrUnavailable
	}
	apps, err := appsclient.NewForConfigAndClient(config, client)
	if err != nil {
		return nil, ErrUnavailable
	}
	return &kubeCluster{auth: auth, core: core, apps: apps}, nil
}

func (k *kubeCluster) ReviewToken(ctx context.Context, spec authv1.TokenReviewSpec) (authv1.TokenReviewStatus, error) {
	review, err := k.auth.TokenReviews().Create(ctx, &authv1.TokenReview{Spec: spec}, metav1.CreateOptions{})
	if err != nil || review == nil {
		return authv1.TokenReviewStatus{}, ErrUnavailable
	}
	return review.Status, nil
}

func (k *kubeCluster) Pod(ctx context.Context, namespace, name string) (*corev1.Pod, error) {
	return k.core.Pods(namespace).Get(ctx, name, metav1.GetOptions{})
}

func (k *kubeCluster) ReplicaSet(ctx context.Context, namespace, name string) (*appsv1.ReplicaSet, error) {
	return k.apps.ReplicaSets(namespace).Get(ctx, name, metav1.GetOptions{})
}
