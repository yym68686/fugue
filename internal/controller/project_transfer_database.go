package controller

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"slices"

	"fugue/internal/model"
	"fugue/internal/pgisolation"
	"fugue/internal/runtime"
	"fugue/internal/store"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type transferDatabase struct {
	src, dst   string
	app        model.App
	db         model.BackingService
	state      *coldPostgresState
	rv         string
	scheduling runtime.SchedulingConstraints
}

func transferDatabaseApp(x store.ProjectTransferSnapshot, db model.BackingService) (model.App, error) {
	for _, app := range x.Apps {
		for _, binding := range app.Bindings {
			if binding.ServiceID == db.ID && (db.OwnerAppID == "" || db.OwnerAppID == app.ID) {
				app.TenantID = x.Plan.TargetTenantID
				binding.TenantID = app.TenantID
				db.TenantID = app.TenantID
				app.Bindings = []model.ServiceBinding{binding}
				app.BackingServices = []model.BackingService{db}
				return app, nil
			}
		}
	}
	return model.App{}, fmt.Errorf("no bound application for service %s", db.ID)
}

// A new operation may never use an old physical receipt. A retained claim
// also needs live proof of its identity and that no copy could have run.
func replaceableTransferPlan(st *coldPostgresState, previous, next model.Operation, appID, serviceID, sourceUID, name string) bool {
	planned := st.Phase == "planned" && st.FileDigest == "" && st.ControlDigest == "" && (st.PrimaryPVCUID == "" || st.SystemID != "")
	// Legacy transfers requested storage after fencing. Their journal can
	// hold source hashes even when the destination was never provisioned.
	unallocated := st.Phase == "copying" && st.PrimaryPVCUID != "" && st.SystemID != "" && st.FileDigest != "" && st.ControlDigest != ""
	if (!planned && !unallocated) || !st.DirectBootstrap || st.OfflineSource || st.IntentHash == "" || st.IntentHash != previous.ID ||
		st.ServiceID != serviceID || st.AppID != appID || st.SourceUID != sourceUID || st.SourceName != name || st.TargetName != name ||
		st.PrimaryPrepared || st.SeedUID != "" || st.TargetUID != "" ||
		st.StreamDigest != "" || st.SeedName != "" || len(st.RetainedAttempts) != 0 {
		return false
	}
	old, want := previous.ProjectTransfer, next.ProjectTransfer
	return previous.Status == model.OperationStatusFailed && previous.Type == model.OperationTypeProjectTransfer &&
		previous.TenantID == next.TenantID && old != nil && want != nil && old.ProjectID == want.ProjectID &&
		old.SourceTenantID == want.SourceTenantID && old.TargetTenantID == want.TargetTenantID &&
		slices.Contains(old.AppIDs, appID) && slices.Contains(old.ServiceIDs, serviceID)
}

func (s *Service) prepareTransferDatabase(ctx context.Context, c *kubeClient, op model.Operation, x store.ProjectTransferSnapshot, db model.BackingService, src, dst string) (*transferDatabase, error) {
	app, err := transferDatabaseApp(x, db)
	if err != nil {
		return nil, err
	}
	db.TenantID = app.TenantID
	pg := *db.Spec.Postgres
	name := pg.ServiceName
	source, found, err := c.getCloudNativePGCluster(ctx, src, name)
	if err != nil {
		return nil, err
	}
	m := source.Metadata
	if !found || m.DeletionTimestamp != "" || m.UID == "" || len(m.OwnerReferences) != 0 ||
		m.Labels[runtime.FugueLabelTenantID] != op.TenantID || m.Labels[runtime.FugueLabelBackingServiceID] != db.ID ||
		source.Spec.Instances != 1 || source.Status.CurrentPrimary == "" {
		return nil, fmt.Errorf("source primary identity, retention or instance count unverified")
	}
	if owner := m.Annotations[coldMigrationAnnotation]; owner != op.ID && (owner != "" || m.Annotations["cnpg.io/fencedInstances"] != "" && m.Annotations["cnpg.io/fencedInstances"] != "[]" || source.Status.ReadyInstances != 1 || source.Status.SystemID == "") {
		return nil, fmt.Errorf("source is unavailable or already fenced")
	}
	st, rv, err := loadColdState(ctx, c, dst, db.ID)
	if err != nil {
		return nil, err
	}
	var retained *coldPostgresState
	if st != nil && st.IntentHash != op.ID {
		previous, err := s.Store.GetOperation(st.IntentHash)
		if err != nil || !replaceableTransferPlan(st, previous, op, app.ID, db.ID, m.UID, name) || st.SystemID != "" && st.SystemID != source.Status.SystemID {
			return nil, fmt.Errorf("another migration owns the retained destination")
		}
		retained, st = st, nil // Preserve the journal resourceVersion for CAS.
	}
	if st == nil {
		if source.Status.SystemID == "" || m.Annotations[coldMigrationAnnotation] != "" || !cloudNativePGClusterNonHibernated(source) || m.Annotations[coldReconciliationAnnotation] != "" {
			return nil, fmt.Errorf("cannot establish source system identity before fencing")
		}
		// No existing target is adopted by name alone. On retry the operation,
		// both immutable identities and the physical receipt must all match.
		if _, ok, err := c.getCloudNativePGCluster(ctx, dst, name); err != nil {
			return nil, err
		} else if ok {
			return nil, fmt.Errorf("destination database already exists")
		}
		paths := []string{"services/" + url.PathEscape(name), "secrets/" + url.PathEscape(runtime.ManagedPostgresCredentialSecretName(db.ID, app.ID, pg))}
		if retained == nil || retained.PrimaryPVCUID == "" {
			paths = append(paths, "persistentvolumeclaims/"+url.PathEscape(name+"-1"))
		}
		for _, path := range paths {
			if _, exists, err := c.getRawObject(ctx, "/api/v1/namespaces/"+url.PathEscape(dst)+"/"+path); err != nil {
				return nil, err
			} else if exists {
				return nil, fmt.Errorf("destination resource %s already exists", path)
			}
		}
		var pod kubePod
		var capacity string
		st, pod, capacity, err = inspectColdPrimary(ctx, c, src, source)
		if err != nil {
			return nil, err
		}
		if coldPrimaryUnstarted(pod) || !coldSourcePodOwned(pod, m.UID) {
			return nil, fmt.Errorf("source primary is not owned by the running cluster")
		}
		size, err := resource.ParseQuantity(capacity)
		if err != nil || size.Sign() <= 0 || source.Spec.Storage.StorageClass == "" {
			return nil, fmt.Errorf("source storage is not verifiable")
		}
		targetSize, err := maximumRecoveryStorageSize(pg.StorageSize, size.String())
		if err != nil {
			return nil, err
		}
		st.TargetSize, st.TargetClass = targetSize, source.Spec.Storage.StorageClass
		st.ServiceID, st.AppID, st.IntentHash = db.ID, app.ID, op.ID
		st.TargetName, st.TargetRuntime, st.TargetNode = name, pg.RuntimeID, st.SourceNode
		st.DirectBootstrap = true
		st.SourceSpecHash = store.PostgresSpecFingerprint(pg)
		// CNPG clears status.systemID when the instance is fenced. Persist
		// its live identity before stopping, including across controller restarts.
		st.SystemID = source.Status.SystemID
		if retained != nil && retained.PrimaryPVCUID != "" {
			if err := recoverTransferReservation(ctx, c, dst, retained, st); err != nil {
				return nil, err
			}
		}
		if err := saveColdState(ctx, c, dst, st, &rv); err != nil {
			return nil, err
		}
	}
	if !transferSourceMatches(source, st, op.ID) {
		return nil, fmt.Errorf("source PostgreSQL identity changed since planning")
	}
	if st.IntentHash != op.ID || st.AppID != app.ID || st.TargetName != name || st.SourceName != name || st.SourceUID != m.UID || st.SourceSpecHash != store.PostgresSpecFingerprint(pg) || !st.DirectBootstrap || st.OfflineSource || st.TargetNode == "" || st.TargetNode != st.SourceNode {
		return nil, fmt.Errorf("another migration owns the retained destination")
	}
	if st.Phase == "planned" {
		if err := s.verifyColdSourceIdentity(ctx, c, src, st); err != nil {
			return nil, err
		}
	} else if st.TransferVolume == nil || (st.Phase != "rebinding" && st.Phase != "verified") {
		return nil, fmt.Errorf("incompatible active database transfer journal")
	}
	rid := pg.RuntimeID
	if rid == "" {
		rid = app.Spec.RuntimeID
	}
	rt, err := s.Store.GetRuntime(rid)
	if err != nil {
		return nil, err
	}
	placement := runtime.SchedulingForRuntime(rt)
	if placement.NodeSelector == nil {
		placement.NodeSelector = map[string]string{}
	}
	placement.NodeSelector[kubeHostnameLabelKey] = st.SourceNode
	move := &transferDatabase{src: src, dst: dst, state: st, db: db, app: app, rv: rv, scheduling: placement}
	if err := s.isolateTransferTarget(ctx, c, move); err != nil {
		return nil, err
	}
	return move, nil
}

func (s *Service) isolateTransferTarget(ctx context.Context, c *kubeClient, m *transferDatabase) error {
	meta := metav1.ObjectMeta{Namespace: m.dst, Name: m.state.TargetName}
	if err := s.reconcilePostgresIngress(ctx, c, meta, m.db, false); err != nil {
		return err
	}
	// An external policy could independently grant access. Require a complete
	// readback of the controller-only policy before placing any tenant data.
	var list networkingv1.NetworkPolicyList
	if _, err := c.doJSON(ctx, http.MethodGet, "/apis/networking.k8s.io/v1/namespaces/"+url.PathEscape(m.dst)+"/networkpolicies", nil, &list); err != nil {
		return err
	}
	want := pgisolation.Desired(s.Config.ControlPlaneNamespace, m.dst, m.state.TargetName, m.db, false, nil)
	snap := pgisolation.Inspect(list.Items, want)
	if list.Continue != "" || snap.Managed == nil || len(snap.External) != 0 || !reflect.DeepEqual(snap.Managed.Spec, want.Spec) || snap.Managed.Labels[pgisolation.ServiceLabel] != m.db.ID {
		return fmt.Errorf("destination database isolation is not established")
	}
	return nil
}

// A missing live ID is only valid under this attempt's exact fence. The
// independent on-disk ID and the restored primary must both match the plan.
func transferSourceMatches(src kubeCloudNativePGCluster, st *coldPostgresState, opID string) bool {
	if opID == "" || st.IntentHash != opID || st.SystemID == "" || src.Metadata.UID != st.SourceUID || src.Status.CurrentPrimary != st.SourcePVC || src.Metadata.DeletionTimestamp != "" {
		return false
	}
	if src.Status.SystemID != "" {
		return src.Status.SystemID == st.SystemID
	}
	return src.Metadata.Annotations[coldMigrationAnnotation] == opID && (src.Metadata.Annotations["cnpg.io/fencedInstances"] == `["*"]` || cloudNativePGHibernationAnnotation(src) == runtime.CloudNativePGHibernationOn)
}

func (m *transferDatabase) ensureCredential(ctx context.Context, c *kubeClient, pg model.AppPostgresSpec) error {
	name := runtime.ManagedPostgresCredentialSecretName(m.db.ID, m.app.ID, pg)
	collection := "/api/v1/namespaces/" + url.PathEscape(m.dst) + "/secrets"
	live, exists, err := c.getRawObject(ctx, collection+"/"+url.PathEscape(name))
	if err != nil {
		return err
	}
	if exists {
		meta := normalizeKubeMap(live["metadata"])
		if objectLabels(live)[runtime.FugueLabelBackingServiceID] != m.db.ID || objectLabels(live)[runtime.FugueLabelTenantID] != m.app.TenantID || normalizeKubeMap(meta["annotations"])[coldMigrationAnnotation] != m.state.IntentHash {
			return fmt.Errorf("destination database credential ownership changed")
		}
		return nil
	}
	for _, obj := range runtime.BuildManagedAppChildObjects(m.app, runtime.SchedulingConstraints{}, nil) {
		meta := normalizeKubeMap(obj["metadata"])
		if obj["kind"] != "Secret" || meta["name"] != name || meta["namespace"] != m.dst {
			continue
		}
		meta["annotations"] = map[string]string{coldMigrationAnnotation: m.state.IntentHash}
		obj["metadata"] = meta
		_, err := c.doRequest(ctx, http.MethodPost, collection, "application/json", obj, nil)
		return err
	}
	return fmt.Errorf("no credential rendered for the destination database")
}

// Resume only the original cluster. The rollback path has already restored
// and checked both ends of its volume binding.
func (m *transferDatabase) releaseSource(ctx context.Context, c *kubeClient, op model.Operation) error {
	st := m.state
	live, found, err := c.getCloudNativePGCluster(ctx, m.src, st.SourceName)
	if err != nil {
		return err
	}
	if !found || live.Metadata.UID != st.SourceUID {
		return fmt.Errorf("cannot verify original database before resuming")
	}
	if live.Metadata.Annotations[coldMigrationAnnotation] != op.ID {
		return nil
	}
	annotations := map[string]any{coldMigrationAnnotation: nil, "cnpg.io/fencedInstances": nil}
	if st.TransferVolume != nil {
		if cloudNativePGHibernationAnnotation(live) != runtime.CloudNativePGHibernationOn {
			return fmt.Errorf("source hibernation ownership changed")
		}
		annotations[coldReconciliationAnnotation] = nil
		annotations[runtime.CloudNativePGHibernationAnno] = runtime.CloudNativePGHibernationOff
	} else if live.Metadata.Annotations["cnpg.io/fencedInstances"] != `["*"]` {
		return fmt.Errorf("source fence no longer matches transfer")
	}
	body := map[string]any{"metadata": map[string]any{"uid": st.SourceUID, "resourceVersion": live.Metadata.ResourceVersion, "annotations": annotations}}
	_, err = c.doRequest(ctx, http.MethodPatch, cloudNativePGClusterAPIPath(m.src, st.SourceName), "application/merge-patch+json", body, nil)
	return err
}

func (s *Service) finishDatabaseTransfer(ctx context.Context, c *kubeClient, m *transferDatabase) error {
	st := m.state
	if err := s.reconcilePostgresIngress(ctx, c, metav1.ObjectMeta{Namespace: m.dst, Name: st.TargetName}, m.db, true); err != nil {
		return err
	}
	if err := m.setReclaimPolicy(ctx, c, m.targetRef(), st.TransferVolume.Policy); err != nil {
		return err
	}
	if err := m.retireEmptyCluster(ctx, c, m.src, st.SourceUID); err != nil {
		return err
	}
	return m.releaseTransferJournal(ctx, c)
}

func (m *transferDatabase) releaseTransferJournal(ctx context.Context, c *kubeClient) error {
	if m.rv == "" || m.state.IntentHash == "" {
		return fmt.Errorf("missing transfer journal identity")
	}
	released := coldPostgresState{Version: 1, ServiceID: m.state.ServiceID, Phase: "released", IntentHash: m.state.IntentHash}
	return saveColdState(ctx, c, m.dst, &released, &m.rv)
}
