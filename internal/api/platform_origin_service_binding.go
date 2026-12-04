package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/originbinding"
	"fugue/internal/platformconfig"
	"fugue/internal/releaseproof"
	"fugue/internal/runtime"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
)

// Set only after the declarative admission fence and compatible readers
// are verified. Existing API releases never issue a VIP lease implicitly.
func originServiceIssuanceEnabled(app model.App) bool {
	// In-place replacement does not have a Controller-owned retirement
	// checkpoint: Kubernetes can stop its old ReplicaSet independently.
	if !model.AppSafeZeroDowntimeRolloutEnabled(app.Spec) ||
		os.Getenv("FUGUE_EDGE_ORIGIN_SERVICE_FENCE") != "true" || os.Getenv("FUGUE_EDGE_ORIGIN_SERVICE_ISSUANCE") != "true" {
		return false
	}
	enrolled, err := originbinding.SelectApplication(strings.TrimSpace(os.Getenv("FUGUE_EDGE_ORIGIN_DIRECT_TARGETS")), app.TenantID, app.ID)
	return err == nil && enrolled
}

func hasCallerSuppliedOriginLease(snapshot platformconfig.RuntimeSnapshot) bool {
	for _, release := range snapshot.Releases {
		if release.OriginBinding != nil {
			return true
		}
	}
	for _, partition := range snapshot.RetainedTrafficPartitions {
		for _, route := range partition.Routes {
			for _, upstream := range route.Upstreams {
				if upstream.OriginBinding != nil {
					return true
				}
			}
		}
	}
	return false
}

func containsOriginServiceBinding(value any) bool {
	switch node := value.(type) {
	case map[string]any:
		for key, child := range node {
			if key == "origin_binding" || containsOriginServiceBinding(child) {
				return true
			}
		}
	case []any:
		for _, child := range node {
			if containsOriginServiceBinding(child) {
				return true
			}
		}
	}
	return false
}

func (c *managedAppStatusClient) reserveOriginServiceBinding(ctx context.Context, cluster string, snapshot managedAppKubeSnapshot, proof releaseproof.Readiness, fact *platformconfig.ReleaseObservation) error {
	if !proof.Ready || proof.ServiceUID == "" || proof.ServicePort == 0 || fact.RuntimeID == "" || cluster == "" {
		return nil
	}
	want := snapshot.serviceDetails[releaseproof.NamespacedKey(proof.Namespace, proof.ServiceName)]
	if want.Metadata.ResourceVersion == "" || len(validation.IsDNS1123Label(proof.Namespace)) != 0 || len(validation.IsDNS1123Label(proof.ServiceName)) != 0 {
		return nil
	}
	if _, err := originbinding.ServiceAddress(fact.UpstreamURL, proof.ServicePort); err != nil {
		return nil
	}
	wantHost := proof.ServiceName + "." + proof.Namespace + ".svc.cluster.local"
	if u, _ := url.Parse(fact.UpstreamURL); u.Hostname() != wantHost {
		return nil
	}
	path := originServiceAPIPath(proof.Namespace, proof.ServiceName)
	var svc corev1.Service
	if err := c.doJSON(ctx, path, &svc); err != nil {
		if isKubeNotFound(err) {
			return nil
		}
		return err
	}
	if string(svc.UID) != proof.ServiceUID || svc.ResourceVersion != want.Metadata.ResourceVersion ||
		svc.Namespace != proof.Namespace || svc.Name != proof.ServiceName ||
		svc.Labels[runtime.FugueLabelManagedBy] != runtime.FugueLabelManagedByValue ||
		svc.Labels[runtime.FugueLabelAppID] != fact.AppID || svc.Labels[runtime.FugueLabelTenantID] != fact.TenantID {
		return nil
	}
	ip, err := originbinding.InspectService(&svc, proof.ServicePort)
	if err != nil || ip.String() != want.Spec.ClusterIP {
		return nil
	}
	attested, err := c.attestOriginCohort(ctx, snapshot, proof)
	if err != nil || !attested {
		return err
	}
	// Never lock the Service that the runtime or the rollout controller
	// owns. Even a revision Deployment can replace its Pod template in place.
	// Serve only through a separate Service pinned to the proven cohort.
	alias := revisionOriginService(&svc, snapshot, proof, fact.ID)
	if alias == nil {
		return nil
	}
	svc, ready, err := c.captureRevisionOriginService(ctx, alias, proof)
	if err != nil || !ready {
		return err
	}
	path = originServiceAPIPath(svc.Namespace, svc.Name)
	ip, err = originbinding.InspectService(&svc, proof.ServicePort)
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	issued, until, change, err := originbinding.Reserve(&svc, now)
	if err != nil {
		return err
	}
	if change != nil {
		if err := c.patchOriginServiceLease(ctx, path, *change); err != nil {
			if isKubeNotFound(err) || originKubeConflict(err) {
				return nil
			}
			return err
		}
	}
	// A persisted reservation is not evidence that admission is enforcing
	// its rules. Recheck even when this observation reused a time bucket.
	if err := c.verifyOriginServiceAdmission(ctx, path, svc.UID); err != nil {
		return err
	}
	fact.OriginBinding = &model.EdgeOriginServiceBinding{
		ClusterID: cluster, TenantID: fact.TenantID, AppID: fact.AppID, ReleaseID: fact.ID,
		RuntimeID: fact.RuntimeID, ServiceUID: string(svc.UID), ClusterIP: ip.String(), Port: proof.ServicePort,
		IssuedAt: issued, ValidUntil: until,
	}
	return nil
}

func (c *managedAppStatusClient) verifyOriginServiceAdmission(ctx context.Context, path string, uid types.UID) error {
	// Dry-run only. This changes an unrelated label, not the address or a
	// selector, so the base Service API would normally accept it.
	body := []map[string]any{
		{"op": "test", "path": "/metadata/uid", "value": uid},
		{"op": "add", "path": "/metadata/labels/fugue.pro~1origin-service-fence-check", "value": "dry-run"},
	}
	err := c.doRequest(ctx, http.MethodPatch, path+"?dryRun=All", "application/json-patch+json", body, nil)
	var failure *kubeStatusError
	if !errors.As(err, &failure) || (failure.StatusCode != http.StatusForbidden && failure.StatusCode != http.StatusUnprocessableEntity) ||
		!strings.Contains(failure.Message, "protected origin Service identity and forwarding shape are immutable") {
		return errors.New("origin service admission fence was not verified")
	}
	return nil
}

func originServiceAPIPath(namespace, service string) string {
	base := "/api/v1/namespaces/" + url.PathEscape(namespace) + "/services"
	if service == "" {
		return base
	}
	return base + "/" + url.PathEscape(service)
}

func (c *managedAppStatusClient) patchOriginServiceLease(ctx context.Context, path string, change originbinding.LeaseMutation) error {
	// Test before writing. A replacement at the same name must never receive
	// the old Service's reservation, even if the client raced its deletion.
	body := []map[string]any{
		{"op": "test", "path": "/metadata/uid", "value": change.UID},
		{"op": "test", "path": "/metadata/resourceVersion", "value": change.ResourceVersion},
	}
	// Use an object field merge after the CAS tests without losing existing
	// annotations. The new map was copied from the exact read above.
	body = append(body, map[string]any{"op": "add", "path": "/metadata/finalizers", "value": change.Finalizers})
	annotations := change.Annotations
	if change.Until == nil {
		delete(annotations, originbinding.ServiceLeaseUntil)
	} else {
		annotations[originbinding.ServiceLeaseUntil] = change.Until.UTC().Format(time.RFC3339Nano)
	}
	body = append(body, map[string]any{"op": "add", "path": "/metadata/annotations", "value": annotations})
	return c.doRequest(ctx, http.MethodPatch, path, "application/json-patch+json", body, nil)
}

// This cleanup remains enabled even if issuance is disabled during rollback.
// Conflicts are harmless: the next pass rereads the exact Service before
// releasing it. The Service itself is the durable record across restarts.
func (s *Server) StartBackgroundOriginServiceCleanup(ctx context.Context) {
	if os.Getenv("FUGUE_EDGE_ORIGIN_SERVICE_FENCE") != "true" {
		return
	}
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		run, cancel := context.WithTimeout(ctx, 20*time.Second)
		err := s.cleanupOriginServiceLeases(run)
		cancel()
		if err != nil && ctx.Err() == nil && s.log != nil {
			s.log.Printf("origin service lease cleanup pending: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Server) cleanupOriginServiceLeases(ctx context.Context) error {
	client, err := s.managedAppStatusClient()
	if err != nil {
		return err
	}
	defer client.closeIdleConnections()
	query := url.Values{"labelSelector": {originRevisionLabel + "=true"}, "limit": {"500"}}
	items, err := listTypedKubeResources[corev1.Service](ctx, client, "/api/v1/services?"+query.Encode())
	if err != nil {
		return err
	}
	var result error
	for i := range items {
		svc := &items[i]
		if ctx.Err() != nil {
			return ctx.Err()
		}
		now := time.Now().UTC()
		if svc.Labels[originRevisionLabel] == "true" && svc.DeletionTimestamp == nil {
			if err := client.deleteIdleRevisionOriginService(ctx, svc, now); err != nil {
				result = err
			}
			continue
		}
		change, err := originbinding.Release(svc, now)
		if err != nil {
			result = fmt.Errorf("service %s/%s: %w", svc.Namespace, svc.Name, err)
		} else if change != nil {
			if err = client.patchOriginServiceLease(ctx, originServiceAPIPath(svc.Namespace, svc.Name), *change); err != nil {
				var conflict *kubeStatusError
				if !isKubeNotFound(err) && !(errors.As(err, &conflict) && (conflict.StatusCode == http.StatusConflict || conflict.StatusCode == http.StatusUnprocessableEntity)) {
					result = err
				}
			}
		}
	}
	return result
}
