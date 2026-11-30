package releaseguardian

import (
	"context"
	"encoding/json"
	"errors"

	"fugue/internal/productioncontrol"
	"fugue/internal/releaseguardian/participation"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The index is only a lookup pointer. Resolve the exact sealed journal and
// immutable terminal result for this physical Node and serving Service.
// Do not treat that history as proof that the old Pods still exist or serve.
func (store *AuthorityStore) observeNodeRecoveryHistory(ctx context.Context, member productioncontrol.ParticipationMember,
	baseline participation.MemberObservation) (*participation.RecoveryNodeHistory, error) {
	core := store.client.CoreV1()
	node, err := core.Nodes().Get(ctx, member.Node, metav1.GetOptions{})
	if err != nil || !liveRecoveryObject(node, "", member.Node) || recoveryObjectVersion(node) != baseline.Node ||
		node.Labels[recoveryGroupLabel] != member.Group || node.Labels[recoveryEdgeRole] != "true" || !readyRecoveryNode(node) {
		return nil, errors.New("node-local recovery target changed since the phase observation")
	}
	serviceName := baseline.Service.Object.Name
	service, err := core.Services(store.namespace).Get(ctx, serviceName, metav1.GetOptions{})
	if err != nil || !liveRecoveryObject(service, store.namespace, serviceName) ||
		recoveryObjectVersion(service) != baseline.Service.Object {
		return nil, errors.New("node-local recovery serving Service changed since the phase observation")
	}
	configs := core.ConfigMaps(store.namespace)
	indexName := NodeWorkerIndexName(member.Group)
	indexMap, err := configs.Get(ctx, indexName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil || !liveRecoveryObject(indexMap, store.namespace, indexName) {
		return nil, errors.New("node-local Worker index is unavailable")
	}
	index, err := ReadNodeWorkerIndex(indexMap, member.Group)
	if err != nil {
		return nil, err
	}
	head, found := index.Nodes[member.NodeUID]
	if !found {
		return nil, nil
	}

	archiveName := NodeWorkerArchiveName(head.JournalDigest)
	archive, err := configs.Get(ctx, archiveName, metav1.GetOptions{})
	if err != nil || !liveRecoveryObject(archive, store.namespace, archiveName) {
		return nil, errors.New("node-local Worker index lacks its exact archive")
	}
	j, err := ReadArchivedNodeWorkerJournal([]byte(archive.Data["journal.json"]))
	if err != nil || j.Digest != head.JournalDigest || j.Recipient.Group != member.Group ||
		j.Recipient.Node != member.Node || j.NodeUID != member.NodeUID || j.ServiceUID != baseline.Service.Object.UID ||
		!isTerminalWorkerRecord(archive, store.namespace, j, "node-worker-archive", "journal.json") {
		return nil, errors.New("node-local Worker archive does not bind the current physical member and serving Service")
	}
	resultName := NodeWorkerResultName(j.Digest)
	receipt, err := configs.Get(ctx, resultName, metav1.GetOptions{})
	if err != nil || !liveRecoveryObject(receipt, store.namespace, resultName) ||
		!isTerminalWorkerRecord(receipt, store.namespace, j, "node-worker-result", "result.json") {
		return nil, errors.New("node-local Worker history lacks its exact immutable result")
	}
	var terminal NodeWorkerResult
	if decodeStrict([]byte(receipt.Data["result.json"]), &terminal) != nil || !terminal.MatchesJournal(j) ||
		terminal.Outcome == "expired_without_cutover" || terminal.Activation.Generation != head.Generation ||
		(terminal.NativeClaim != nil && !validNativeWorkerClaim(store.namespace, member.Group, *terminal.NativeClaim)) {
		return nil, errors.New("node-local Worker result is not the indexed finalized activation")
	}
	if receipt.CreationTimestamp.IsZero() || archive.CreationTimestamp.IsZero() ||
		archive.CreationTimestamp.Before(&receipt.CreationTimestamp) {
		return nil, errors.New("node-local Worker archive does not follow its result")
	}
	projectionName := NodeWorkerProjectionName(member.Group, member.Node)
	projection, err := configs.Get(ctx, projectionName, metav1.GetOptions{})
	if err != nil || !liveRecoveryObject(projection, store.namespace, projectionName) ||
		validateNodeWorkerProjection(projection, projectionName, member.Group, member.Node) != nil || len(projection.Data) != 0 {
		return nil, errors.New("node-local Worker journal projection is not proven empty")
	}

	activation := terminal.Activation
	workerUID, workerProcess := j.CandidateWorkerUID, j.CandidateProcess
	port := j.CandidateHTTPSPort()
	if terminal.Outcome == "reverted" {
		workerUID, workerProcess = j.PredecessorWorkerUID, j.PredecessorProcess
		port = 18443
		if activation.ActiveSlot == "b" {
			port = 28443
		}
	}
	raw, err := json.Marshal(activation)
	if err != nil {
		return nil, errors.New("node-local Worker activation cannot be encoded")
	}
	return &participation.RecoveryNodeHistory{
		Index: recoveryObjectVersion(indexMap), Archive: recoveryObjectVersion(archive), Result: recoveryObjectVersion(receipt),
		Projection: recoveryObjectVersion(projection),
		Service:    *baseline.Service, FrontPodUID: j.Recipient.PodUID, WorkerPodUID: workerUID, WorkerProcess: workerProcess,
		Outcome: terminal.Outcome, ActivatedAt: activation.UpdatedAt.UTC(),
		ActivationDigest: digest(append(raw, '\n')), ListenerPort: port,
		Worker: participation.RecoveryWorkerAuthority{
			RecordDigest: j.Digest, Slot: activation.ActiveSlot, FrontGeneration: activation.Generation,
			BundleGeneration: activation.BundleGeneration, Source: activation.WorkerSourceCommit, ImageDigest: activation.WorkerImageDigest,
		},
	}, nil
}
