package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"fugue/internal/model"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/store"
	"k8s.io/apimachinery/pkg/api/resource"
)

const coldMigrationAnnotation = "fugue.pro/cold-migration"

type coldPostgresState struct {
	// Set only for a cross-workspace handoff of the same disk. The original
	// claim reference and the volume UID survive a controller interruption.
	TransferVolume    *transferVolume         `json:"transfer_volume,omitempty"`
	Version           int                     `json:"version"`
	ServiceID         string                  `json:"service_id"`
	AppID             string                  `json:"app_id"`
	SourceName        string                  `json:"source_name"`
	SourceUID         string                  `json:"source_uid"`
	SourcePVC         string                  `json:"source_pvc"`
	SourcePVCUID      string                  `json:"source_pvc_uid"`
	SourcePV          string                  `json:"source_pv"`
	SourcePodUID      string                  `json:"source_pod_uid"`
	SourceNode        string                  `json:"source_node"`
	SourceSpecHash    string                  `json:"source_spec_hash"`
	TargetRuntime     string                  `json:"target_runtime"`
	TargetNode        string                  `json:"target_node"`
	TargetClass       string                  `json:"target_class"`
	TargetSize        string                  `json:"target_size"`
	SeedName          string                  `json:"seed_name"`
	SeedUID           string                  `json:"seed_uid"`
	TargetName        string                  `json:"target_name"`
	TargetUID         string                  `json:"target_uid"`
	Endpoint          string                  `json:"endpoint"`
	EndpointUID       string                  `json:"endpoint_uid,omitempty"`
	Image             string                  `json:"image"`
	SourceImageID     string                  `json:"source_image_id"`
	SystemID          string                  `json:"system_id"`
	FileDigest        string                  `json:"file_digest"`
	StreamDigest      string                  `json:"stream_digest"`
	ControlDigest     string                  `json:"control_digest"`
	Phase             string                  `json:"phase"`
	OfflineSource     bool                    `json:"offline_source,omitempty"`
	SourceReader      string                  `json:"source_reader,omitempty"`
	SourceReaderUID   string                  `json:"source_reader_uid,omitempty"`
	SourceDataPath    string                  `json:"source_data_path,omitempty"`
	SourceMountPath   string                  `json:"source_mount_path,omitempty"`
	SourceRunAsUser   int64                   `json:"source_run_as_user,omitempty"`
	SourceRunAsGroup  int64                   `json:"source_run_as_group,omitempty"`
	SourceNodes       []string                `json:"source_nodes,omitempty"`
	SourceTolerations []runtimepkg.Toleration `json:"source_tolerations,omitempty"`
	IntentHash        string                  `json:"intent_hash,omitempty"`
	RetainedAttempts  []coldRetainedAttempt   `json:"retained_attempts,omitempty"`
	DirectBootstrap   bool                    `json:"direct_bootstrap,omitempty"`
	PrimaryPVCUID     string                  `json:"primary_pvc_uid,omitempty"`
	PrimaryPrepared   bool                    `json:"primary_prepared,omitempty"`
}

type coldRetainedAttempt struct {
	TargetName    string `json:"target_name"`
	TargetUID     string `json:"target_uid"`
	SeedName      string `json:"seed_name"`
	SeedUID       string `json:"seed_uid"`
	StorageClass  string `json:"storage_class"`
	IntentHash    string `json:"intent_hash"`
	PrimaryPVCUID string `json:"primary_pvc_uid,omitempty"`
}

func coldStateName(serviceID string) string {
	h := sha256.Sum256([]byte(serviceID))
	return "pg-cold-" + hex.EncodeToString(h[:12])
}
func coldStatePath(ns, id string) string {
	return "/api/v1/namespaces/" + url.PathEscape(ns) + "/configmaps/" + coldStateName(id)
}

func loadColdState(ctx context.Context, c *kubeClient, ns, id string) (*coldPostgresState, string, error) {
	obj, found, err := c.getRawObject(ctx, coldStatePath(ns, id))
	if err != nil || !found {
		return nil, "", err
	}
	m := normalizeKubeMap(obj["metadata"])
	data := normalizeKubeMap(obj["data"])
	var st coldPostgresState
	raw, _ := data["state.json"].(string)
	if json.Unmarshal([]byte(raw), &st) != nil || st.Version != 1 || st.ServiceID != id || objectStringField(m, "resourceVersion") == "" {
		return nil, "", fmt.Errorf("cold recovery state is invalid")
	}
	// Finished workspace transfers leave a reusable, versioned slot. Keep
	// the CAS precondition for the next writer without requiring delete
	// privileges on arbitrary ConfigMaps.
	if st.Phase == "released" && st.IntentHash != "" && st.SourceUID == "" && st.TargetUID == "" && st.TransferVolume == nil {
		return nil, objectStringField(m, "resourceVersion"), nil
	}
	return &st, objectStringField(m, "resourceVersion"), nil
}

func saveColdState(ctx context.Context, c *kubeClient, ns string, st *coldPostgresState, rv *string) error {
	raw, err := json.Marshal(st)
	if err != nil {
		return err
	}
	m := map[string]any{"name": coldStateName(st.ServiceID), "namespace": ns, "labels": map[string]string{"fugue.pro/cold-service": st.ServiceID}}
	method, path := http.MethodPost, "/api/v1/namespaces/"+url.PathEscape(ns)+"/configmaps"
	if *rv != "" {
		method, path = http.MethodPut, coldStatePath(ns, st.ServiceID)
		m["resourceVersion"] = *rv
	}
	var out map[string]any
	_, err = c.doRequest(ctx, method, path, "application/json", map[string]any{"apiVersion": "v1", "kind": "ConfigMap", "metadata": m, "data": map[string]string{"state.json": string(raw)}}, &out)
	if err != nil {
		return fmt.Errorf("persist cold recovery phase %s: %w", st.Phase, err)
	}
	*rv = objectStringField(normalizeKubeMap(out["metadata"]), "resourceVersion")
	return nil
}

func (s *Service) prepareColdState(ctx context.Context, c *kubeClient, op model.Operation, app model.App, source kubeCloudNativePGCluster, pg model.AppPostgresSpec, targetRuntime model.Runtime) (*coldPostgresState, string, error) {
	ns := runtimepkg.NamespaceForTenant(app.TenantID)
	existing, rv, err := loadColdState(ctx, c, ns, op.ServiceID)
	if err != nil {
		return nil, "", err
	}
	if existing != nil {
		if existing.TargetClass != pg.StorageClassName {
			return s.replanColdStorage(ctx, c, ns, op, app, existing, rv, pg)
		}
		if existing.AppID != app.ID || existing.TargetRuntime != pg.RuntimeID || existing.TargetClass != pg.StorageClassName || (existing.IntentHash != "" && existing.IntentHash != store.PostgresSpecFingerprint(pg)) {
			return nil, "", fmt.Errorf("conflicting cold migration intent; retained state must be resolved first")
		}
		return existing, rv, nil
	}
	target, err := store.ManagedPostgresOperationTargetForApp(app, op.ServiceID)
	if err != nil || target == nil {
		return nil, "", fmt.Errorf("cold recovery requires an independent bound service")
	}
	if op.ServiceID == "" {
		return nil, "", fmt.Errorf("cold recovery supports independent services only")
	}
	st, pod, capacity, err := inspectColdPrimary(ctx, c, ns, source)
	if err != nil {
		return nil, "", err
	}
	node, err := recoveryStorageTargetNode(ctx, c, targetRuntime, pg.StorageClassName, pg.PrimaryNodeName)
	if err != nil {
		return nil, "", err
	}
	// Destination-only recovery headroom. The source request and filesystem are
	// never changed; the final 10Gi live expansion is a separate operation.
	q, err := resource.ParseQuantity(capacity)
	if err != nil || q.Sign() <= 0 {
		return nil, "", fmt.Errorf("source capacity unavailable")
	}
	size, err := maximumRecoveryStorageSize(pg.StorageSize, resource.NewQuantity(q.Value()+(2<<30), resource.BinarySI).String())
	if err != nil {
		return nil, "", err
	}
	st.ServiceID, st.AppID = op.ServiceID, app.ID
	st.SourceSpecHash = store.PostgresSpecFingerprint(target.Postgres)
	st.TargetRuntime, st.TargetNode, st.TargetClass, st.TargetSize = pg.RuntimeID, node, pg.StorageClassName, size
	st.Endpoint, st.IntentHash = model.PostgresEndpointName(target.Postgres), store.PostgresSpecFingerprint(pg)
	h := sha256.Sum256([]byte(op.ServiceID + source.Metadata.UID + pg.RuntimeID + pg.StorageClassName))
	suffix := hex.EncodeToString(h[:8])
	st.SeedName = "pg-seed-" + suffix
	st.TargetName = "pg-restored-" + suffix
	st.DirectBootstrap = true
	if coldPrimaryUnstarted(pod) {
		if err := prepareColdOfflineReader(ctx, c, ns, source, pod, st); err != nil {
			return nil, "", err
		}
	}
	if err := saveColdState(ctx, c, ns, st, &rv); err != nil {
		return nil, "", err
	}
	return st, rv, nil
}

// Both storage recovery and workspace transfer attest the same fenced primary.
func inspectColdPrimary(ctx context.Context, c *kubeClient, ns string, source kubeCloudNativePGCluster) (*coldPostgresState, kubePod, string, error) {
	pvc, found, err := c.getPersistentVolumeClaim(ctx, ns, source.Status.CurrentPrimary)
	if err != nil {
		return nil, kubePod{}, "", err
	}
	if !found || pvc.Status.Phase != "Bound" || pvc.Metadata.UID == "" || pvc.Spec.VolumeName == "" || pvc.Metadata.Labels["cnpg.io/cluster"] != source.Metadata.Name {
		return nil, kubePod{}, "", fmt.Errorf("source primary PVC identity is incomplete")
	}
	raw, found, err := c.getRawObject(ctx, cloudNativePGClusterAPIPath(ns, source.Metadata.Name))
	if err != nil || !found {
		return nil, kubePod{}, "", fmt.Errorf("source cluster unavailable")
	}
	spec := normalizeKubeMap(raw["spec"])
	if spec["walStorage"] != nil || len(mapSlice(spec["tablespaces"])) > 0 || spec["replica"] != nil {
		return nil, kubePod{}, "", fmt.Errorf("cold migration requires a single primary PGDATA volume without external WAL/tablespaces")
	}
	pod, found, err := c.getPod(ctx, ns, source.Status.CurrentPrimary)
	if err != nil || !found || pod.ObservedUID == "" {
		return nil, kubePod{}, "", fmt.Errorf("source primary Pod identity unavailable")
	}
	sourceNode, found, err := managedPostgresPVCNode(ctx, c, ns, pvc.Metadata.Name)
	offline := coldPrimaryUnstarted(pod)
	if err != nil || !found || (sourceNode != pod.Spec.NodeName && !offline) {
		return nil, kubePod{}, "", fmt.Errorf("source Pod/PVC node identity mismatch")
	}
	imageID := ""
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == "postgres" {
			imageID = cs.ImageID
		}
	}
	if offline {
		imageID, err = coldPeerImageID(ctx, c, ns, source, pod)
		if err != nil {
			return nil, kubePod{}, "", err
		}
	}
	imageID = strings.TrimPrefix(imageID, "docker-pullable://")
	_, digest, ok := strings.Cut(imageID, "@sha256:")
	if !ok || len(digest) != 64 {
		return nil, kubePod{}, "", fmt.Errorf("source postgres immutable image digest unavailable")
	}
	image := ""
	for _, container := range pod.Spec.Containers {
		if container.Name == "postgres" {
			ref, _, _ := strings.Cut(container.Image, "@")
			image = ref + "@sha256:" + digest
		}
	}
	if image == "" {
		return nil, kubePod{}, "", fmt.Errorf("source postgres image reference unavailable")
	}
	return &coldPostgresState{Version: 1, SourceName: source.Metadata.Name, SourceUID: source.Metadata.UID,
		SourcePVC: pvc.Metadata.Name, SourcePVCUID: pvc.Metadata.UID, SourcePV: pvc.Spec.VolumeName,
		SourcePodUID: pod.ObservedUID, SourceNode: sourceNode, Image: image, SourceImageID: imageID, Phase: "planned"}, pod, pvc.Status.Capacity["storage"], nil
}
