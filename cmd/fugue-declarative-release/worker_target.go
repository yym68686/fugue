package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"fugue/internal/declarativerelease"
)

func bindWorkerTargets(registry declarativerelease.Registry, selected []declarativerelease.PlanRelease) error {
	byID := make(map[string]declarativerelease.Component, len(registry.Components))
	for _, c := range registry.Components {
		byID[c.ID] = c
	}
	for i := range selected {
		c := byID[selected[i].ComponentID]
		if c.Workload.Container != "edge" || c.Transition != nil {
			if _, err := os.Lstat(filepath.Join(filepath.Dir(c.IntentPath), "idle-slot.json")); !os.IsNotExist(err) {
				return fmt.Errorf("unexpected idle slot declaration on %s", c.ID)
			}
			continue
		}
		r := declarativerelease.PlanRelease{ComponentID: c.ID, IntentPath: c.IntentPath, Workload: c.Workload, ManifestPath: c.ManifestPath, ManifestVariables: c.ManifestVariables, Delivery: c.Delivery}
		raw, err := releaseManifest(r)
		if err != nil {
			return err
		}
		selected[i].WorkerTarget, err = nodeWorkerTarget(r, raw)
		if err != nil {
			return fmt.Errorf("bind node Worker %s: %w", c.ID, err)
		}
	}
	return nil
}

func releaseManifest(r declarativerelease.PlanRelease) ([]byte, error) {
	raw, err := os.ReadFile(r.ManifestPath)
	if err != nil {
		return nil, err
	}
	return declarativerelease.MaterializeManifestTemplate(raw, r.ManifestVariables)
}

// The direct writer runs the live unselected Front checks before mutation.
// Pin their input here so a missing file or skipped image gate cannot turn
// recovery of an isolated standby into an ordinary direct rollout.
func checkFrontGuard(r declarativerelease.PlanRelease) error {
	if r.UnreadyFrontGuardDigest == "" {
		return nil
	}
	path := filepath.Join(filepath.Dir(r.IntentPath), "unselected-front.json")
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > 16<<10 {
		return errors.New("unready Front requires a regular isolation guard")
	}
	raw, err := os.ReadFile(path)
	if err != nil || fmt.Sprintf("sha256:%x", sha256.Sum256(raw)) != r.UnreadyFrontGuardDigest {
		return errors.New("unready Front isolation guard differs from the release intent")
	}
	var guard struct {
		Unready, VerifyImagesBeforeRoll bool
		Namespace, DaemonSet            string
	}
	if json.Unmarshal(raw, &guard) != nil || !guard.Unready || !guard.VerifyImagesBeforeRoll ||
		guard.Namespace != r.Workload.Namespace || guard.DaemonSet != r.Workload.Name {
		return errors.New("unready Front requires the exact target and image verification")
	}
	return nil
}

func checkedManifest(r declarativerelease.PlanRelease) ([]byte, error) {
	if err := checkFleetFiles(r); err != nil {
		return nil, err
	}
	if err := checkFrontGuard(r); err != nil {
		return nil, err
	}
	raw, err := releaseManifest(r)
	if err != nil {
		return nil, err
	}
	if r.Workload.Container == "edge" && r.Transition == nil {
		t, err := nodeWorkerTarget(r, raw)
		if err != nil {
			return nil, err
		}
		if r.WorkerTarget == nil || *r.WorkerTarget != *t {
			return nil, errors.New("node Worker scope or idle slot declaration differs from the immutable plan")
		}
	}
	return raw, nil
}

func nodeWorkerTarget(r declarativerelease.PlanRelease, manifest []byte) (*declarativerelease.WorkerTarget, error) {
	set, err := declarativerelease.DecodeResourceSet(bytes.NewReader(manifest))
	if err != nil {
		return nil, err
	}
	primary, err := set.Primary(r.Workload)
	if err != nil {
		return nil, err
	}
	template := mapField(mapField(primary, "spec"), "template")
	labels := mapStringField(mapField(template, "metadata"), "labels")
	pod := mapField(template, "spec")
	node := mapStringField(pod, "nodeSelector")["kubernetes.io/hostname"]
	if claimed := labels["fugue.io/edge-node"]; node == "" || claimed != "" && claimed != node || stringValue(pod["nodeName"]) != "" {
		return nil, errors.New("Worker node label and hostname selector do not identify one node")
	}
	t := &declarativerelease.WorkerTarget{Scope: "node", Group: labels["fugue.io/edge-group-id"], Node: node, Slot: labels["fugue.io/edge-slot"]}
	path := filepath.Join(filepath.Dir(r.IntentPath), "idle-slot.json")
	info, err := os.Lstat(path)
	if r.Workload.Kind != "DaemonSet" {
		if !os.IsNotExist(err) {
			return nil, errors.New("unexpected idle slot declaration on non-fixed Worker")
		}
		return t, nil
	}
	if err != nil || !info.Mode().IsRegular() || info.Size() > 1<<20 {
		return nil, errors.New("fixed Worker requires a regular idle-slot.json declaration")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	guard, err := decodeJSONObject(raw)
	if err != nil {
		return nil, err
	}
	slot, specified := guard["slot"]
	// v1 declarations omitted the original fixed slot.
	if !specified {
		slot = "a"
	}
	next := mapField(guard, "next")
	if guard["schema"] != "fugue.idle-fixed-worker-replacement/v1" || guard["node"] != node || guard["group"] != t.Group ||
		guard["namespace"] != r.Workload.Namespace || slot != t.Slot || next["component"] != r.ComponentID || next["controller"] != r.Workload.Name {
		return nil, errors.New("idle Worker declaration does not match the manifest target")
	}
	t.NodeUID = stringValue(guard["nodeUID"])
	t.IdleSlotDigest = fmt.Sprintf("sha256:%x", sha256.Sum256(raw))
	return t, nil
}

// Verify the installed Pod's own receipt, independently of any older
// preparation journal that shares its slot. Use the monitor's full decoder
// so an individual terminal result cannot stand in for a verified release.
func verifyIdleInstallation(in io.Reader) error {
	var pin struct {
		Component, Source, ImageDigest, ReleasePlanDigest, ReleaseDigest, RecordDigest string
		ControllerUID, IdleSlotDigest                                                  string
		Data                                                                           map[string]string
	}
	raw, err := io.ReadAll(io.LimitReader(in, 2<<20))
	if err != nil || len(raw) >= 2<<20 || decodeStrictJSON(raw, &pin) != nil {
		return errors.New("invalid idle installation witness")
	}
	b, err := decodeStoredMonitorBundle(pin.Data)
	if err != nil {
		return fmt.Errorf("verify installed Worker release: %w", err)
	}
	r, final := b.Record, b.Terminal.Final
	if r.Component != pin.Component || r.ConfigSHA != pin.Source || r.ArtifactDigest != pin.ReleaseDigest ||
		r.ReleasePlanDigest != pin.ReleasePlanDigest || r.RecordDigest != pin.RecordDigest ||
		b.Artifact.TopDigest != pin.ImageDigest || final.ImageID != pin.ImageDigest ||
		final.UID != pin.ControllerUID || final.Generation != 1 || final.Desired != 1 ||
		b.Prepared.Prewrite.Present || b.Terminal.ForwardApplyCount != 1 || b.Terminal.LKGApplyCount != 0 {
		return errors.New("idle Worker differs from its first verified installation")
	}
	for _, release := range b.Plan.Releases {
		if release.ComponentID == pin.Component && release.Workload.Kind == "DaemonSet" &&
			release.Workload.Name == "fugue-"+pin.Component && release.WorkerTarget != nil &&
			release.WorkerTarget.Scope == "node" && release.WorkerTarget.IdleSlotDigest == pin.IdleSlotDigest {
			return nil
		}
	}
	return errors.New("installed Worker declaration is not bound to the verified release")
}
