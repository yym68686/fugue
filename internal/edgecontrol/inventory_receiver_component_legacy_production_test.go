package edgecontrol

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"fugue/internal/declarativerelease"
)

const inventoryReceiverReceiptPath = "component/inventory-receiver-receipt.json"

type inventoryReceiverCandidateReceipt struct {
	Schema                               string                           `json:"schema"`
	BaseCommit                           string                           `json:"base_commit"`
	ProductionMutationAllowed            bool                             `json:"production_mutation_allowed"`
	AuthorityCutoverAllowedWithoutWorker bool                             `json:"authority_cutover_allowed_without_worker_candidate"`
	Artifact                             inventoryReceiverArtifactReceipt `json:"artifact"`
	GroupRegistry                        string                           `json:"group_registry"`
	InventoryContract                    inventoryReceiverContractReceipt `json:"inventory_contract"`
	FaultDomain                          inventoryReceiverFaultReceipt    `json:"fault_domain"`
	Rollout                              inventoryReceiverRolloutReceipt  `json:"rollout"`
	Rollback                             inventoryReceiverRollbackReceipt `json:"rollback"`
}

type inventoryReceiverArtifactReceipt struct {
	Role         string `json:"role"`
	Repository   string `json:"repository"`
	Dockerfile   string `json:"dockerfile"`
	BuildPackage string `json:"build_package"`
}

type inventoryReceiverContractReceipt struct {
	Path                       string `json:"path"`
	Method                     string `json:"method"`
	Authentication             string `json:"authentication"`
	QueryCredentialsAllowed    bool   `json:"query_credentials_allowed"`
	Component                  string `json:"component"`
	ArtifactKind               string `json:"artifact_kind"`
	Scope                      string `json:"scope"`
	Node                       string `json:"node"`
	Cursor                     string `json:"cursor"`
	LegacyWorkerAbsenceAllowed bool   `json:"legacy_worker_absence_allowed"`
}

type inventoryReceiverFaultReceipt struct {
	State                 string `json:"state"`
	Signature             string `json:"signature"`
	Publication           string `json:"publication"`
	CrossGroupTransaction bool   `json:"cross_group_transaction"`
	StaleGroupBehavior    string `json:"stale_group_behavior"`
}

type inventoryReceiverRolloutReceipt struct {
	ArtifactBatches     int    `json:"artifact_batches"`
	GroupSource         string `json:"group_source"`
	GroupsAreSequential bool   `json:"groups_are_sequential"`
}

type inventoryReceiverRollbackReceipt struct {
	Artifact                  string `json:"artifact"`
	State                     string `json:"state"`
	AutomaticCrossGroupAction bool   `json:"automatic_cross_group_action"`
}

func TestInventoryReceiverCandidateSelectsOneControlArtifactAndPhysicallyIsolatesGroups(t *testing.T) {
	t.Parallel()

	receiptRaw, err := os.ReadFile(inventoryReceiverReceiptPath)
	if err != nil {
		t.Fatal(err)
	}
	var receipt inventoryReceiverCandidateReceipt
	if err := decodeStrictInventoryReceiverJSON(receiptRaw, &receipt); err != nil {
		t.Fatal(err)
	}
	if receipt.Schema != "edge-control-inventory-receiver-candidate/v1" || receipt.BaseCommit != "b9b75596bb84ba701c843b1bafa961cadc74d223" ||
		!receipt.ProductionMutationAllowed || receipt.AuthorityCutoverAllowedWithoutWorker ||
		receipt.Artifact.Role != "fugue-artifact://edge-control" || receipt.Artifact.Repository != "ghcr.io/yym68686/fugue-edge-control" ||
		receipt.Artifact.Dockerfile != "Dockerfile.edge-control" || receipt.Artifact.BuildPackage != "./cmd/fugue-edge-control" ||
		receipt.InventoryContract.Path != GroupAuthorityInventoryHeartbeatPathV1 || receipt.InventoryContract.Method != "POST" ||
		receipt.InventoryContract.Authentication != "platform component Bearer identity" || receipt.InventoryContract.QueryCredentialsAllowed ||
		receipt.InventoryContract.Component != "edge-worker" || receipt.InventoryContract.ArtifactKind != "edge_route_bundle" ||
		!receipt.InventoryContract.LegacyWorkerAbsenceAllowed || receipt.FaultDomain.CrossGroupTransaction ||
		receipt.FaultDomain.StaleGroupBehavior != "preserve only that group last-known-good publication" ||
		receipt.GroupRegistry != "deploy/releases/edge-groups.json" || receipt.Rollout.ArtifactBatches != 1 ||
		receipt.Rollout.GroupSource != "edge_group_registry" || !receipt.Rollout.GroupsAreSequential ||
		receipt.Rollback.AutomaticCrossGroupAction {
		t.Fatalf("unsafe inventory receiver receipt: %+v", receipt)
	}

	registryFile, err := os.Open(filepath.Join("../..", receipt.GroupRegistry))
	if err != nil {
		t.Fatal(err)
	}
	registry, err := declarativerelease.DecodeEdgeGroupRegistry(registryFile)
	_ = registryFile.Close()
	if err != nil {
		t.Fatal(err)
	}
	for _, group := range registry.Groups {
		raw, err := os.ReadFile(filepath.Join("../..", group.Control.ManifestPath))
		if err != nil {
			t.Fatal(err)
		}
		raw, err = declarativerelease.MaterializeManifestTemplate(raw, group.Control.ManifestVariables)
		if err != nil {
			t.Fatalf("materialize %s resources: %v", group.Control.ID, err)
		}
		for _, other := range registry.Groups {
			if other.ID == group.ID {
				continue
			}
			if bytes.Contains(raw, []byte(other.GroupID)) || bytes.Contains(raw, []byte(other.Control.Workload.Name)) {
				t.Fatalf("%s resource set crosses into %s", group.Control.ID, other.Control.ID)
			}
		}
		validateInventoryReceiverResourceSet(t, raw, group.GroupID, group.ID)
	}
}

func decodeStrictInventoryReceiverJSON(raw []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("inventory receiver receipt contains trailing data")
	}
	return nil
}
