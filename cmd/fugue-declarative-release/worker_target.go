package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"

	"fugue/internal/declarativerelease"
)

// Check the fetched revision without switching the checkout or executing
// code from it. The plan and execution bundle remain bound to the original
// commit. A later release may change an unrelated workload's rollout, but
// cannot transfer ownership or change the worker or its guards.
func verifyWorkerInputs(args []string) error {
	if len(args) != 4 || !edgeSourceSHAPattern.MatchString(args[3]) {
		return errors.New("usage: verify-worker-inputs PLAN COMPONENT FETCHED_SHA")
	}
	plan, err := readPlan(args[1])
	if err != nil {
		return err
	}
	r, err := selectedRelease(plan, args[2])
	if err != nil || r.WorkerTarget == nil || r.WorkerTarget.IdleSlotDigest == "" {
		return errors.New("selected release is not a fixed Worker installation")
	}
	if strings.HasPrefix(r.IntentPath, fleetRoot) {
		// A generated Worker is authorized by the fleet policy checkout,
		// independent of the earlier immutable image commit. The plan and
		// all of its execution guards must still be current at dispatch.
		if err := verifyPlanCheckout(plan, ""); err != nil {
			return err
		}
		head, err := exec.Command("git", "rev-parse", "HEAD").Output()
		if err != nil || strings.TrimSpace(string(head)) != args[3] {
			return errors.New("generated Worker requires the current main checkout")
		}
		_, err = checkedManifest(r)
		return err
	}
	return checkWorkerInputs(plan.HeadSHA, args[3], r.ComponentID, r.IntentPath)
}

func checkWorkerInputs(revision, main, id, intent string) error {
	if err := exec.Command("git", "merge-base", "--is-ancestor", revision, main).Run(); err != nil {
		return fmt.Errorf("worker revision %s is not an ancestor of fetched main %s", revision, main)
	}
	const groupPath = "deploy/releases/edge-groups.json"
	paths := []string{
		filepath.Dir(intent), groupPath, ".github/actions/deploy-declarative-component/action.yml",
		"scripts/replace_idle_worker_slot.py", "scripts/retire_edge_workloads.py", "deploy/environments/production/edge-workload-retire/config.json",
		"scripts/run_node_worker_handoff.py", "scripts/retire_front_hostport.py", "scripts/front_connection_witness.py",
		"scripts/observe_front_candidate.py", "scripts/reconcile_front_probe_transport.py",
	}
	changed, err := exec.Command("git", append([]string{"diff", "--name-only", "--no-renames", revision, main, "--"}, paths...)...).Output()
	if err != nil {
		return fmt.Errorf("compare worker guard inputs: %w", err)
	}
	if len(changed) > 0 {
		return fmt.Errorf("worker %s inputs changed on main: %s", id, changed)
	}
	groupRaw, err := exec.Command("git", "show", revision+":"+groupPath).Output()
	if err != nil {
		return fmt.Errorf("read worker groups: %w", err)
	}
	groups, err := declarativerelease.DecodeEdgeGroupRegistry(bytes.NewReader(groupRaw))
	if err != nil {
		return err
	}
	var snapshots [2]declarativerelease.Registry
	for i, ref := range []string{revision, main} {
		raw, err := exec.Command("git", "show", ref+":deploy/releases/components.json").Output()
		if err != nil {
			return fmt.Errorf("read component registry at %s: %w", ref, err)
		}
		if len(raw) > 1<<20 {
			return fmt.Errorf("component registry at %s exceeds the decoding limit", ref)
		}
		registry, err := declarativerelease.DecodeRegistry(bytes.NewReader(raw))
		if err != nil {
			return err
		}
		canonical, err := declarativerelease.CanonicalJSON(registry)
		if err != nil || !bytes.Equal(bytes.TrimSpace(raw), canonical) {
			return fmt.Errorf("non-canonical Worker registry at %s", ref)
		}
		if registry.EdgeGroupRegistryPath != groupPath {
			return errors.New("unexpected Worker group registry path")
		}
		snapshots[i], err = declarativerelease.MergeEdgeGroupRegistry(registry, groups)
		if err != nil {
			return err
		}
	}
	return compareWorkerRegistries(snapshots[0], snapshots[1], id, intent)
}

func compareWorkerRegistries(original, current declarativerelease.Registry, id, intent string) error {
	if len(original.Components) != len(current.Components) {
		return errors.New("release inventory changed on main")
	}
	found := false
	for i, before := range original.Components {
		after := current.Components[i]
		if before.ID == id {
			found = true
			if before.IntentPath != intent || !reflect.DeepEqual(before, after) {
				return fmt.Errorf("fixed Worker %s changed on main", id)
			}
			continue
		}
		// Only settings private to a different component can advance.
		// Compare every other field, including any fields added in future.
		before.SourceRoots = after.SourceRoots
		before.Workload.HealthTimeoutSeconds = after.Workload.HealthTimeoutSeconds
		before.Workload.RolloutMode = after.Workload.RolloutMode
		if !reflect.DeepEqual(before, after) {
			return fmt.Errorf("component %s ownership or shared release inputs changed on main", before.ID)
		}
	}
	if !found {
		return fmt.Errorf("fixed Worker %s is absent from the registry", id)
	}
	return nil
}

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
