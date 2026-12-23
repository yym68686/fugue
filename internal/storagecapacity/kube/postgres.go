package kube

import (
	"context"
	"net/url"
	"strings"

	"fugue/internal/model"
	"fugue/internal/runtime"
	sc "fugue/internal/storagecapacity"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Use a small projection: never record connection settings or Secret values
// in an adoption review. The existing stable Service survives the handoff.
type postgresOwner struct {
	Metadata metav1.ObjectMeta `json:"metadata"`
	Spec     struct {
		Instances int    `json:"instances"`
		Image     string `json:"imageName"`
		Storage   struct {
			Class string `json:"storageClass"`
			Size  string `json:"size"`
		} `json:"storage"`
		WAL         any   `json:"walStorage"`
		Tablespaces []any `json:"tablespaces"`
	} `json:"spec"`
	Status struct {
		SystemID   string             `json:"systemID"`
		Ready      int                `json:"readyInstances"`
		Primary    string             `json:"currentPrimary"`
		Conditions []metav1.Condition `json:"conditions"`
	} `json:"status"`
}

func InspectPostgres(ctx context.Context, get Get, svc model.BackingService, expected, helper, operation string) (sc.LegacySource, *sc.Blocker) {
	s := sc.LegacySource{Namespace: runtime.NamespaceForTenant(svc.TenantID), ServiceID: svc.ID}
	pg := svc.Spec.Postgres
	if pg == nil || svc.OwnerAppID != "" || svc.ID == "" || pg.ServiceName == "" || pg.Instances != 1 || pg.SynchronousReplicas != 0 || pg.FailoverTargetRuntimeID != "" || pg.StorageClassName != sc.PostgresLegacyClass {
		return s, sc.Unsupported("only a single standalone LocalPV PostgreSQL primary can be adopted")
	}
	s.Cluster, s.Claim, s.Class = pg.ServiceName, pg.ServiceName+"-1", pg.StorageClassName
	s.Limit, _ = model.ParseStorageBytes(pg.StorageSize)
	s.ServiceHash = sc.Digest(*pg)
	return inspectVolume(ctx, get, s, helper, operation, func(s *sc.LegacySource, pvc corev1.PersistentVolumeClaim) string {
		if len(pvc.OwnerReferences) != 1 || pvc.Labels["cnpg.io/cluster"] != s.Cluster || pvc.Labels["cnpg.io/instanceName"] != s.Claim || pvc.Labels["cnpg.io/pvcRole"] != "PG_DATA" || pvc.Labels["cnpg.io/instanceRole"] != "primary" {
			return "unexpected PostgreSQL PVC role or owner"
		}
		ref := pvc.OwnerReferences[0]
		if ref.UID == "" || ref.APIVersion != runtime.CloudNativePGAPIVersion || ref.Kind != runtime.CloudNativePGClusterKind || ref.Name != s.Cluster || ref.Controller == nil || !*ref.Controller {
			return "PostgreSQL claim controller mismatch"
		}
		var c postgresOwner
		ns := url.PathEscape(s.Namespace)
		if err := get(ctx, "/apis/"+runtime.CloudNativePGAPIVersion+"/namespaces/"+ns+"/clusters/"+url.PathEscape(s.Cluster), &c); err != nil {
			return "PostgreSQL cluster unavailable"
		}
		m := c.Metadata
		size, err := model.ParseStorageBytes(c.Spec.Storage.Size)
		if m.UID != ref.UID || m.Name != s.Cluster || m.Namespace != s.Namespace || m.DeletionTimestamp != nil || m.Labels[runtime.FugueLabelTenantID] != svc.TenantID || m.Labels[runtime.FugueLabelProjectID] != svc.ProjectID || m.Labels[runtime.FugueLabelBackingServiceID] != svc.ID ||
			c.Spec.Instances != 1 || c.Spec.Storage.Class != s.Class || c.Spec.WAL != nil || len(c.Spec.Tablespaces) > 0 || err != nil || size != s.Limit || c.Status.Primary != s.Claim || c.Spec.Image != pg.Image || !strings.Contains(pg.Image, "@sha256:") {
			return "PostgreSQL placement, image, primary or storage differs from the service"
		}
		s.OwnerUID, s.SystemID = string(ref.UID), c.Status.SystemID
		// CNPG clears status.systemID when no instances are reporting. The
		// pre-stop ID is an expectation only. The controller independently
		// reads pg_control on the byte-verified copy before starting it.
		if expected != "" && (!sc.ValidPostgresID(expected) || s.SystemID != "" && s.SystemID != expected) {
			return "PostgreSQL system identifier changed"
		}
		var endpoint corev1.Service
		name := model.PostgresEndpointName(*pg)
		if err := get(ctx, "/api/v1/namespaces/"+ns+"/services/"+url.PathEscape(name), &endpoint); err != nil || endpoint.Name != name || endpoint.Namespace != s.Namespace || endpoint.DeletionTimestamp != nil || endpoint.UID == "" || endpoint.Labels[runtime.FugueLabelBackingServiceID] != svc.ID || len(endpoint.Spec.Selector) != 2 || endpoint.Spec.Selector["cnpg.io/instanceRole"] != "primary" {
			return "stable PostgreSQL service unavailable"
		}
		selector := endpoint.Spec.Selector["cnpg.io/cluster"]
		if selector != s.Cluster && (operation == "" || selector != sc.PostgresTarget(operation)) {
			return "database traffic is not bound to the expected primary"
		}
		s.EndpointUID = string(endpoint.UID)
		hibernated := false
		for _, cond := range c.Status.Conditions {
			if cond.Type == runtime.CloudNativePGHibernationAnno && cond.Status == metav1.ConditionTrue {
				hibernated = true
			}
		}
		if !pg.Suspended || !hibernated || c.Status.Ready != 0 || m.Annotations[runtime.CloudNativePGHibernationAnno] != runtime.CloudNativePGHibernationOn {
			return "PostgreSQL must be hibernated with no ready instances"
		}
		if !sc.ValidPostgresID(expected) {
			return "supply the PostgreSQL system identifier recorded before hibernation"
		}
		s.SystemID = expected
		return ""
	})
}
