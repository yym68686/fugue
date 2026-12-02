package drainobservation

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"fugue/internal/drainprotocol"
)

// Pod identifies the drain sidecar on a workload verified by Controller.
type Pod struct {
	Name        string
	IP          string
	HostNetwork bool
	UID         string
	Port        int
	AppPorts    []int
}

var directHTTPClient = &http.Client{
	Transport: &http.Transport{
		DialContext:           (&net.Dialer{Timeout: 2 * time.Second}).DialContext,
		ResponseHeaderTimeout: 2 * time.Second,
		IdleConnTimeout:       15 * time.Second,
		MaxIdleConns:          16,
	},
	CheckRedirect: refuseDrainRedirect,
	Timeout:       3 * time.Second,
}

func refuseDrainRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

// Observe requests a current drain receipt from the verified Pod.
func Observe(ctx context.Context, kubernetesClient *http.Client, baseURL, bearerToken, namespace string, pod Pod, allowDirect bool) (drainprotocol.Snapshot, error) {
	var directClient *http.Client
	if allowDirect {
		directClient = directHTTPClient
	}
	return observe(ctx, kubernetesClient, directClient, baseURL, bearerToken, namespace, pod)
}

func observe(ctx context.Context, kubernetesClient, directClient *http.Client, baseURL, bearerToken, namespace string, pod Pod) (drainprotocol.Snapshot, error) {
	port := strconv.Itoa(pod.Port)
	path := "/api/v1/namespaces/" + url.PathEscape(namespace) + "/pods/" + url.PathEscape(pod.Name+":"+port) + "/proxy/drain/observe"
	proxy := *kubernetesClient
	proxy.CheckRedirect = refuseDrainRedirect
	result, err := requestReleasePodDrain(ctx, &proxy, baseURL+path, bearerToken, "kubernetes_pod_proxy", namespace, pod)

	var failure *podDrainProxyError
	if directClient == nil || ctx.Err() != nil || !errors.As(err, &failure) ||
		failure.observation.Cause != "kubernetes_pod_proxy_unavailable" {
		return result, err
	}

	// The Kubernetes host-side proxy can fail while controller-to-Pod traffic
	// works. Only dial the private address captured from the verified Pod, and
	// keep namespace, Pod, nonce and port validation identical on both paths.
	ip, ipErr := netip.ParseAddr(pod.IP)
	if ipErr != nil || !ip.IsPrivate() || ip.Zone() != "" || pod.HostNetwork || pod.UID == "" {
		return result, err
	}
	endpoint := "http://" + net.JoinHostPort(ip.String(), port) + "/drain/observe"
	result, directErr := requestReleasePodDrain(ctx, directClient, endpoint, "", "direct_pod_ip", namespace, pod)
	if directErr != nil {
		return result, errors.Join(err, directErr)
	}
	return result, nil
}

func requestReleasePodDrain(ctx context.Context, client *http.Client, endpoint, bearerToken, transport, namespace string, pod Pod) (result drainprotocol.Snapshot, resultErr error) {
	observation := newPodDrainObservation(ctx, namespace, pod)
	observation.Transport = transport
	fail := func(stage, cause string, err error) error {
		observation.Stage, observation.Cause = stage, cause
		return &podDrainProxyError{observation: observation.finish(ctx), err: err}
	}
	defer func() {
		if resultErr == nil {
			observation.Stage = "complete"
			observation.ActiveConnections = *result.ActiveConnections
		}
		recordPodDrainObservation(observation.finish(ctx))
	}()
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return result, fail("nonce", "random_unavailable", err)
	}
	nonce := hex.EncodeToString(random[:])
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"?nonce="+nonce, nil)
	if err != nil {
		return result, fail("request", "invalid_request", err)
	}
	if bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+bearerToken)
	}
	response, err := client.Do(req)
	if err != nil {
		return result, fail("request", podDrainFailureCause(err), err)
	}
	defer response.Body.Close()
	observation.StatusCode = response.StatusCode
	if response.StatusCode != http.StatusOK {
		if transport == "kubernetes_pod_proxy" && response.StatusCode == http.StatusServiceUnavailable {
			var status metav1.Status
			var extra any
			decoder := json.NewDecoder(io.LimitReader(response.Body, 4096))
			if err := decoder.Decode(&status); err == nil && decoder.Decode(&extra) == io.EOF &&
				status.Kind == "Status" && status.APIVersion == "v1" && status.Status == metav1.StatusFailure &&
				status.Code == http.StatusServiceUnavailable && status.Reason == metav1.StatusReasonServiceUnavailable &&
				strings.HasPrefix(status.Message, "error trying to reach service: ") {
				return result, fail("status", "kubernetes_pod_proxy_unavailable", nil)
			}
		}
		return result, fail("status", "http_status", nil)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, 4097))
	if err != nil {
		return result, fail("body", podDrainFailureCause(err), err)
	}
	if len(body) > 4096 {
		return result, fail("body", "response_too_large", nil)
	}
	decoder := json.NewDecoder(strings.NewReader(string(body)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&result); err != nil {
		return result, fail("receipt", "invalid_json", err)
	}
	var extra any
	if decoder.Decode(&extra) != io.EOF || result.APIVersion != drainprotocol.Version || result.Nonce != nonce || result.Pod != pod.Name || result.Namespace != namespace ||
		result.ActiveConnections == nil || *result.ActiveConnections < 0 || !reflect.DeepEqual(result.AppPorts, pod.AppPorts) {
		return result, fail("receipt", "incomplete_receipt", nil)
	}
	return result, nil
}
