package releaseguardian

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"slices"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/productioncontrol"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// BackupWorkerContinuityObservation is positive, read-only evidence for API
// cleanup. It does not establish the API predecessor, writer revocation,
// object availability, restoration, or permission to deploy.
type BackupWorkerContinuityObservation struct {
	Kubernetes         productioncontrol.ParticipationKubernetesBinding    `json:"kubernetes"`
	Source             RegistryRehomeSource                                `json:"source"`
	Deployment         RecoveryRecordRef                                   `json:"deployment"`
	Pod                RecoveryRecordRef                                   `json:"pod"`
	ContainerStartedAt time.Time                                           `json:"containerStartedAt"`
	Readiness          RegistryRehomeHTTPObservation                       `json:"readiness"`
	StartedAt          time.Time                                           `json:"startedAt"`
	FinishedAt         time.Time                                           `json:"finishedAt"`
	Rollback           string                                              `json:"rollbackRecordDigest"`
	Artifact           productioncontrol.BackupPostgresArtifactObservation `json:"artifact"`
}

// ObserveBackupWorkerContinuity uses the independently pinned recovery archive
// to verify the current Worker and its retained predecessor before collecting
// completion evidence. Pass a GET-only Kubernetes client bound to the enrolled
// TLS endpoint, a dedicated PostgreSQL observer, and no writer credentials.
func ObserveBackupWorkerContinuity(ctx context.Context, client kubernetes.Interface,
	kube productioncontrol.ParticipationKubernetesBinding, database productioncontrol.BackupExecutionObserver, db *sql.DB,
	raw []byte, pin, group string) (BackupWorkerContinuityObservation, error) {
	if db == nil {
		return BackupWorkerContinuityObservation{}, errors.New("backup continuity requires an enrolled PostgreSQL reader")
	}
	return observeBackupWorkerContinuity(ctx, client, kube, database, raw, pin, group, readRegistryRehomeHTTP,
		func(ctx context.Context) (productioncontrol.BackupExecutionObservation, error) {
			return database.Observe(ctx, db)
		},
		func(ctx context.Context, name, uid string, startedAt time.Time) (productioncontrol.BackupPostgresArtifactObservation, error) {
			return database.ObservePostgresArtifact(ctx, db, name, uid, startedAt)
		})
}

func observeBackupWorkerContinuity(ctx context.Context, client kubernetes.Interface,
	kube productioncontrol.ParticipationKubernetesBinding, database productioncontrol.BackupExecutionObserver, raw []byte, pin, group string,
	readHTTP registryRehomeHTTPReader, observe func(context.Context) (productioncontrol.BackupExecutionObservation, error),
	complete func(context.Context, string, string, time.Time) (productioncontrol.BackupPostgresArtifactObservation, error)) (BackupWorkerContinuityObservation, error) {
	var none BackupWorkerContinuityObservation
	if client == nil || kube.Validate() != nil || database.Validate() != nil {
		return none, errors.New("backup continuity requires independently enrolled Kubernetes and PostgreSQL providers")
	}
	archive, err := readReleaseRecoveryArchive(raw, pin)
	if err != nil {
		return none, err
	}
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	worker, err := readBackupWorkerForContinuity(ctx, client, kube, archive, group)
	if err != nil {
		return none, err
	}
	pod, started := worker.pod, worker.started
	now := time.Now().UTC()
	before, err := observe(ctx)
	if err != nil {
		return none, err
	}
	out := registryRehomeHealthEvidence{Route: RegistryRehomeRoute{BackupDatabase: database}}
	var artifact productioncontrol.BackupPostgresArtifactObservation
	err = readRegistryRehomeBackupReadiness(ctx, archive.forward.release, pod, worker.probe, readHTTP, &out, now, before,
		func(ctx context.Context) (productioncontrol.BackupExecutionObservation, error) {
			var err error
			artifact, err = complete(ctx, pod.Name, string(pod.UID), started.Add(registryRehomeBackupClockSkew))
			return artifact.BackupExecutionObservation, err
		})
	if err != nil {
		return none, err
	}
	if artifact.PodName != pod.Name || artifact.ArtifactCount <= 0 || artifact.BytesWritten <= 0 ||
		!artifact.FinishedAt.After(started.Add(registryRehomeBackupClockSkew)) || artifact.FinishedAt.Before(out.BackupScan.OwnerAt) ||
		artifact.FinishedAt.After(artifact.ObservedAt) || artifact.ObservedAt.Sub(artifact.FinishedAt) > 6*time.Hour {
		return none, errors.New("completed backup evidence does not match the exact ready Worker or ownership epoch")
	}
	if err := worker.recheck(ctx, client, kube, archive, group); err != nil {
		return none, err
	}
	return BackupWorkerContinuityObservation{Kubernetes: kube, Source: worker.source, Deployment: worker.placement.Deployment,
		Pod: recoveryRef(&pod), ContainerStartedAt: started, Readiness: out.PodHTTP[0], StartedAt: now, FinishedAt: time.Now().UTC(),
		Rollback: archive.rollback.version.Monitor.RecordDigest, Artifact: artifact}, nil
}

type backupContinuityWorker struct {
	id        declarativerelease.ResourceIdentity
	source    RegistryRehomeSource
	placement rehomePlacement
	pod       corev1.Pod
	started   time.Time
	probe     declarativerelease.HealthProbe
}

func readBackupWorkerForContinuity(ctx context.Context, client kubernetes.Interface, kube productioncontrol.ParticipationKubernetesBinding,
	archive verifiedReleaseRecoveryArchive, group string) (backupContinuityWorker, error) {
	var none backupContinuityWorker
	key, id, err := registryRehomeSourceIdentity(archive, group)
	if err != nil || key.Component != productioncontrol.BackupExecutionReleaseComponent {
		return none, errors.New("backup continuity requires the exact sealed backup execution Worker")
	}
	release := archive.forward.release
	probes, _, err := registryRehomeServingProbes(release, key, id)
	if err != nil || len(probes) != 1 {
		return none, errors.New("backup continuity requires the sealed Worker readiness probe")
	}
	source, placement, err := readBackupContinuityPlacement(ctx, client, kube, archive, group, id)
	if err != nil {
		return none, err
	}
	pods, err := readRehomeHealthPods(ctx, client, id, placement)
	if err != nil || len(pods) != 1 {
		return none, errors.Join(errors.New("backup continuity lacks its exact single serving Worker"), err)
	}
	pod := pods[0]
	started, err := backupReadyContainerStart(pod, release.Workload.Container)
	if err != nil {
		return none, err
	}
	if pod.Name == "" || pod.Spec.Hostname != "" && pod.Spec.Hostname != pod.Name ||
		pod.Spec.SetHostnameAsFQDN != nil && *pod.Spec.SetHostnameAsFQDN {
		return none, errors.New("backup continuity cannot bind the Worker's claim hostname to its Pod name")
	}
	return backupContinuityWorker{id, source, placement, pod, started, probes[0]}, nil
}

func (w backupContinuityWorker) recheck(ctx context.Context, client kubernetes.Interface, kube productioncontrol.ParticipationKubernetesBinding,
	archive verifiedReleaseRecoveryArchive, group string) error {
	after, fresh, err := readBackupContinuityPlacement(ctx, client, kube, archive, group, w.id)
	if err != nil || !reflect.DeepEqual(w.source, after) || w.placement.Deployment != fresh.Deployment ||
		w.placement.Generation != fresh.Generation || !slices.Equal(w.placement.Pods, fresh.Pods) || ctx.Err() != nil {
		return errors.Join(errors.New("backup continuity Worker or its sealed release changed during observation"), err, ctx.Err())
	}
	return nil
}

func readBackupContinuityPlacement(ctx context.Context, client kubernetes.Interface, kube productioncontrol.ParticipationKubernetesBinding,
	archive verifiedReleaseRecoveryArchive, group string, id declarativerelease.ResourceIdentity) (RegistryRehomeSource, rehomePlacement, error) {
	fail := func(err error) (RegistryRehomeSource, rehomePlacement, error) {
		return RegistryRehomeSource{}, rehomePlacement{}, err
	}
	ns, err := client.CoreV1().Namespaces().Get(ctx, id.Namespace, metav1.GetOptions{})
	if err != nil || ns.DeletionTimestamp != nil || string(ns.UID) != kube.NamespaceUID {
		return fail(errors.Join(errors.New("backup continuity namespace does not match the enrolled Kubernetes provider"), err))
	}
	source, err := observeRegistryRehomeSource(ctx, client, archive, group)
	if err != nil {
		return fail(err)
	}
	live, err := client.AppsV1().Deployments(id.Namespace).Get(ctx, id.Name, metav1.GetOptions{})
	if err != nil {
		return fail(err)
	}
	spec, err := declarativerelease.CanonicalJSON(live.Spec)
	if err != nil || live.DeletionTimestamp != nil || live.ResourceVersion == "" || string(live.UID) != source.Deployment.UID ||
		live.Generation != source.Deployment.Generation || digest(spec) != source.Deployment.SpecDigest ||
		derefReplicas(live.Spec.Replicas) != 1 || verifyRegistryRehomeReady(live) != nil {
		return fail(errors.New("backup continuity Deployment changed or no longer has its exact single Worker"))
	}
	pods, err := (&KubeStore{client: client}).nativeServingPods(ctx, live, archive.forward.version.Receipt)
	if err != nil || len(pods) != 1 {
		return fail(errors.Join(errors.New("backup continuity cannot match the actual Worker image to the sealed release"), err))
	}
	return source, rehomePlacement{Deployment: recoveryRef(live), Generation: live.Generation, Pods: pods}, nil
}
