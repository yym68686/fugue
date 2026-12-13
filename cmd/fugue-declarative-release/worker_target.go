package main

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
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

func checkedManifest(r declarativerelease.PlanRelease) ([]byte, error) {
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
