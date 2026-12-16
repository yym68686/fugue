package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"time"

	"fugue/internal/declarativerelease"

	"gopkg.in/yaml.v3"
)

// The production workflow is shared with other independently deployed
// components. Bind the three fleet jobs and global defaults together.
// Unrelated jobs must not supersede an already tested policy.
func fleetLaneDigest(raw []byte) (string, error) {
	var workflow map[string]any
	if err := yaml.Unmarshal(raw, &workflow); err != nil {
		return "", err
	}
	jobs, ok := workflow["jobs"].(map[string]any)
	if !ok || jobs["edge_fleet"] == nil {
		return "", errors.New("missing Edge fleet job")
	}
	lane := map[string]any{"edge_fleet": jobs["edge_fleet"]}
	for _, name := range []string{"edge_fleet_external", "edge_fleet_finish"} {
		if job, ok := jobs[name]; ok {
			lane[name] = job
		}
	}
	workflow["jobs"] = lane
	data, err := declarativerelease.CanonicalJSON(workflow)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("sha256:%x", sha256.Sum256(data)), nil
}

func runFleetLane(args []string, output io.Writer) error {
	if len(args) != 1 {
		return errors.New("usage: fugue-declarative-release fleet-lane")
	}
	var pinned string
	for _, ref := range []string{"HEAD", "origin/main"} {
		raw, err := exec.Command("git", "show", ref+":.github/workflows/ci.yml").Output()
		if err != nil {
			return err
		}
		digest, err := fleetLaneDigest(raw)
		if err != nil {
			return err
		}
		if pinned != "" && pinned != digest {
			return errors.New("Edge fleet workflow superseded")
		}
		pinned = digest
	}
	_, err := fmt.Fprintln(output, pinned)
	return err
}

// The fleet reuses one published image across independent node releases.
// The plan retains the original image revision. The main policy commit,
// per-node intent, resource set and guard all contribute to the plan digest
// through their content-addressed paths. No synthetic Git commit is needed.
const fleetRoot = ".tmp/edge-fleet/"

func checkFleetFiles(release declarativerelease.PlanRelease) error {
	if !strings.HasPrefix(release.IntentPath, fleetRoot) {
		return nil
	}
	dir := filepath.Dir(release.IntentPath)
	if dir != fleetRoot+filepath.Base(dir) || release.ManifestPath != dir+"/resources.json" ||
		release.IntentPath != dir+"/intent.json" {
		return errors.New("invalid fleet release directory")
	}
	hash := sha256.New()
	for _, name := range []string{"authorization.json", "intent.json", "resources.json", "guard.json"} {
		path := filepath.Join(dir, name)
		info, err := os.Lstat(path)
		if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > 4<<20 {
			return fmt.Errorf("fleet input %s is not a bounded regular file", name)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		hash.Write(raw)
		hash.Write([]byte{0})
	}
	if name := map[string]string{"edge": "idle-slot.json", "edge-front": "unselected-front.json", "http3": "ingress.json"}[release.Workload.Container]; name != "" {
		copy, err := os.ReadFile(filepath.Join(dir, name))
		guard, guardErr := os.ReadFile(filepath.Join(dir, "guard.json"))
		if err != nil || guardErr != nil || !bytes.Equal(copy, guard) {
			return errors.New("fleet guard differs from component guard")
		}
	}
	if fmt.Sprintf("%x", hash.Sum(nil)) != filepath.Base(dir) {
		return errors.New("fleet inputs changed after compilation")
	}
	return nil
}

// A prior generated manifest need not exist in the image's source tree.
// Use only the immutable forward bytes of the exact verified predecessor,
// never a template copied back from the live Kubernetes object.
func fleetPredecessor(r declarativerelease.PlanRelease) (monitorBundle, error) {
	store, err := newMonitorStore()
	if err != nil {
		return monitorBundle{}, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	snap, err := store.load(ctx, r.Workload.Namespace, r.ComponentID)
	if err != nil {
		return monitorBundle{}, err
	}
	if err := matchFleetPredecessor(r, snap); err != nil {
		return monitorBundle{}, err
	}
	if r.Workload.Container == "edge-front" {
		if err := unchangedFrontAccount(r.ManifestPath, snap.Bundle.Forward); err != nil {
			return monitorBundle{}, err
		}
	}
	return snap.Bundle, nil
}

func matchFleetPredecessor(r declarativerelease.PlanRelease, snap monitorSnapshot) error {
	b := snap.Bundle
	previous, err := selectedRelease(b.Plan, r.ComponentID)
	if err != nil {
		return err
	}
	if snap.State.RollbackStatus != "" || snap.State.ConsecutiveFailures != 0 ||
		b.Terminal.Status != "verified" || previous.Delivery != nil || previous.Transition != nil ||
		previous.Workload.Name != r.Workload.Name || previous.Workload.Namespace != r.Workload.Namespace ||
		previous.Workload.Kind != r.Workload.Kind || previous.Workload.Container != r.Workload.Container ||
		previous.Workload.FieldManager != r.Workload.FieldManager ||
		b.Artifact.Repository != r.Artifact.Repository || b.Artifact.TopDigest != r.ExpectedPreviousImageDigest ||
		b.Record.ConfigSHA != r.ExpectedPreviousConfigSHA || previous.IntentGeneration+1 != r.IntentGeneration {
		return errors.New("fleet predecessor differs from the verified component monitor")
	}
	return nil
}

// Diagnostics enroll an existing Front by its controller UID. The release
// writer may update its provenance annotations, never the account itself.
func unchangedFrontAccount(path string, previous []byte) error {
	next, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	account := func(raw []byte) ([]map[string]any, error) {
		set, err := declarativerelease.DecodeResourceSet(bytes.NewReader(raw))
		if err != nil {
			return nil, err
		}
		var accounts []map[string]any
		for _, obj := range set.Items {
			if obj["kind"] != "ServiceAccount" {
				continue
			}
			if obj["automountServiceAccountToken"] != false {
				return nil, errors.New("Front token automount is not allowed")
			}
			meta := mapField(obj, "metadata")
			ann := mapField(meta, "annotations")
			for _, key := range []string{"fugue.pro/production-config-sha", "fugue.pro/release-plan-digest", "fugue.pro/artifact-receipt-digest"} {
				delete(ann, key)
			}
			if len(ann) == 0 {
				delete(meta, "annotations")
			}
			accounts = append(accounts, obj)
		}
		return accounts, nil
	}
	before, err := account(previous)
	if err != nil {
		return err
	}
	after, err := account(next)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(before, after) {
		return errors.New("fleet cannot change the Front service account")
	}
	return nil
}

// A separately reconciled diagnostic policy may already be narrowed to
// the immutable DaemonSet selector. Carry that restriction into rollback
// only when the sole difference is the exact placement label. Never copy
// other policy fields or change the verified predecessor record.
func fleetFrontRollback(r declarativerelease.PlanRelease, previous []byte) ([]byte, error) {
	if r.Workload.Container != "edge-front" {
		return previous, nil
	}
	set, err := declarativerelease.DecodeResourceSet(bytes.NewReader(previous))
	if err != nil {
		return nil, err
	}
	controller, err := set.PredecessorPrimary(r.Workload)
	if err != nil {
		return nil, err
	}
	for _, item := range set.Items {
		meta := mapField(item, "metadata")
		if item["kind"] != "NetworkPolicy" || meta["name"] != r.Workload.Name+"-asn-observation" {
			continue
		}
		forward, err := os.ReadFile(r.ManifestPath)
		if err != nil {
			return nil, err
		}
		identity := declarativerelease.ResourceIdentity{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicy",
			Namespace: r.Workload.Namespace, Name: r.Workload.Name + "-asn-observation"}
		desired, err := declarativerelease.ResourceSetItem(forward, identity)
		if err != nil {
			return nil, err
		}
		prior, next := mapField(item, "spec"), mapField(desired, "spec")
		if reflect.DeepEqual(prior, next) {
			return previous, nil
		}
		if err := retainFrontNodeSelector(mapField(controller, "spec"), prior, next); err != nil {
			return nil, err
		}
		return declarativerelease.CanonicalJSON(set)
	}
	return previous, nil
}

func retainFrontNodeSelector(controller, prior, next map[string]any) error {
	const label = "fugue.io/edge-node"
	template := mapField(controller, "template")
	node := mapStringField(mapField(template, "spec"), "nodeSelector")["kubernetes.io/hostname"]
	selector := mapField(controller, "selector")
	match := mapField(selector, "matchLabels")
	oldSelector := mapField(prior, "podSelector")
	old := mapField(oldSelector, "matchLabels")
	if node == "" || match[label] != node || mapStringField(mapField(template, "metadata"), "labels")[label] != node ||
		len(selector) != 1 || len(oldSelector) != 1 || len(old) == 0 || len(match) != len(old)+1 {
		return errors.New("Front diagnostic policy must retain its exact node placement")
	}
	if _, found := old[label]; found {
		return errors.New("Front diagnostic policy already pins a node")
	}
	old[label] = node
	if !reflect.DeepEqual(oldSelector, selector) || !reflect.DeepEqual(prior, next) {
		return errors.New("Front diagnostic policy differs beyond its node selector")
	}
	return nil
}

// The monitor stores the verified plan's intent fields. Recover only those
// fields and verify their canonical digest before binding a successor.
func previousFleetIntent(r declarativerelease.PlanRelease) (declarativerelease.Intent, error) {
	prior := declarativerelease.Intent{APIVersion: declarativerelease.IntentAPIVersion, Kind: declarativerelease.IntentKind,
		Component: r.ComponentID, Generation: r.IntentGeneration, ExpectedPreviousPresent: r.ExpectedPreviousPresent,
		ExpectedPreviousConfigSHA: r.ExpectedPreviousConfigSHA, ExpectedPreviousManifestSHA: r.ExpectedPreviousManifestSHA,
		ExpectedPreviousOCIRevision: r.ExpectedPreviousOCIRevision, ExpectedPreviousImageDigest: r.ExpectedPreviousImageDigest,
		SupersedesFailedConfigSHA: r.SupersedesFailedConfigSHA, UnreadyFrontGuardDigest: r.UnreadyFrontGuardDigest,
		RuntimeResourcesFromForward: r.RuntimeResourcesFromForward, Rollback: "previous-git-lkg"}
	raw, err := declarativerelease.CanonicalJSON(prior)
	if err != nil || fmt.Sprintf("sha256:%x", sha256.Sum256(raw)) != r.IntentDigest {
		return prior, errors.New("verified predecessor intent digest mismatch")
	}
	return prior, nil
}

func fleetComponent(c declarativerelease.Component, dir string) error {
	if c.Workload.Kind != "DaemonSet" || c.Delivery != nil || c.Transition != nil ||
		c.IntentPath != dir+"/intent.json" || c.ManifestPath != dir+"/resources.json" ||
		c.Artifact.Dockerfile != "Dockerfile.edge" || c.Artifact.Context != "." ||
		len(c.ManifestVariables) > 0 || c.Workload.NodeParticipation != "" {
		return errors.New("fleet requires a single direct node DaemonSet")
	}
	prefixes := map[string]string{"edge": "edge-worker-fleet-", "http3": "edge-client-http3-", "edge-front": "edge-client-front-"}
	prefix, ok := prefixes[c.Workload.Container]
	if !ok || !strings.HasPrefix(c.ID, prefix) || c.Workload.Name != "fugue-"+strings.Replace(c.ID, "edge-client-", "edge-", 1) {
		return errors.New("unsupported fleet component identity")
	}
	return nil
}

func runFleetPlan(args []string, output io.Writer) error {
	if len(args) != 3 {
		return errors.New("usage: fugue-declarative-release fleet-plan DIR OCI_REVISION")
	}
	dir, revision := args[1], args[2]
	if !strings.HasPrefix(dir, fleetRoot) || dir != fleetRoot+filepath.Base(dir) || len(filepath.Base(dir)) != 64 {
		return errors.New("expected a content-addressed fleet declaration")
	}
	if len(revision) != 40 {
		return errors.New("invalid fleet image source")
	}
	raw, err := os.ReadFile(dir + "/components.json")
	if err != nil {
		return err
	}
	registry, err := declarativerelease.DecodeRegistry(bytes.NewReader(raw))
	if err != nil {
		return err
	}
	if len(registry.Components) != 1 || registry.EdgeGroupRegistryPath != "" {
		return errors.New("one fleet component required")
	}
	c := registry.Components[0]
	if err := fleetComponent(c, dir); err != nil {
		return err
	}
	if err := verifyFleetAuthorization(revision, declarativerelease.PlanRelease{ComponentID: c.ID, Artifact: c.Artifact, Workload: c.Workload, IntentPath: c.IntentPath, ManifestPath: c.ManifestPath}, ""); err != nil {
		return err
	}
	intent, err := loadIntent(c.IntentPath)
	if err != nil {
		return err
	}
	if intent.SupersedesFailedConfigSHA != "" || len(intent.RuntimeResourcesFromForward) != 0 ||
		c.Workload.Container == "edge" && intent.ExpectedPreviousPresent ||
		c.Workload.Container == "edge-front" && !intent.ExpectedPreviousPresent {
		return errors.New("unsupported fleet successor")
	}
	base, err := exec.Command("git", "rev-parse", revision+"^").Output()
	if err != nil {
		return err
	}
	plan, err := declarativerelease.BuildPlan(registry, strings.TrimSpace(string(base)), revision, []string{c.IntentPath, c.ManifestPath})
	if err != nil {
		return err
	}
	if err := bindWorkerTargets(registry, plan.Releases); err != nil {
		return err
	}
	prev := map[string]declarativerelease.Intent{}
	if intent.ExpectedPreviousPresent {
		b, err := fleetPredecessor(declarativerelease.PlanRelease{ComponentID: c.ID, Workload: c.Workload, Artifact: c.Artifact, ManifestPath: c.ManifestPath,
			ExpectedPreviousConfigSHA: intent.ExpectedPreviousConfigSHA, ExpectedPreviousImageDigest: intent.ExpectedPreviousImageDigest,
			IntentGeneration: intent.Generation})
		if err != nil {
			return err
		}
		r, err := selectedRelease(b.Plan, c.ID)
		if err != nil {
			return err
		}
		prior, err := previousFleetIntent(r)
		if err != nil {
			return err
		}
		prev[c.ID] = prior
	}
	bound, err := declarativerelease.BindIntents(registry, plan, map[string]declarativerelease.Intent{c.ID: intent}, prev,
		map[string]string{c.ID: intent.ExpectedPreviousConfigSHA})
	if err != nil {
		return err
	}
	if _, err := checkedManifest(bound.Releases[0]); err != nil {
		return err
	}
	encoded, err := declarativerelease.CanonicalJSON(bound)
	if err != nil {
		return err
	}
	_, err = output.Write(append(encoded, '\n'))
	return err
}

// Fleet executions are authorized by a separate main commit pinning an
// already published OCI release. Keep running the current guards rather
// than checking out older code from the image source.
func verifyPlanCheckout(plan declarativerelease.Plan, image string) error {
	var fleet bool
	for _, r := range plan.Releases {
		if strings.HasPrefix(r.IntentPath, fleetRoot) {
			fleet = true
		}
	}
	if !fleet {
		return verifyReleaseCheckout(plan.HeadSHA)
	}
	if len(plan.Releases) != 1 {
		return errors.New("one node transition per fleet plan")
	}
	return verifyFleetAuthorization(plan.HeadSHA, plan.Releases[0], image)
}

func verifyFleetAuthorization(revision string, r declarativerelease.PlanRelease, image string) error {
	if err := checkFleetFiles(r); err != nil {
		return err
	}
	dir := filepath.Dir(r.IntentPath)
	raw, err := os.ReadFile(filepath.Join(dir, "authorization.json"))
	if err != nil {
		return err
	}
	var auth struct{ Commit, PolicyDigest, Component, Node, NodeUID, Group string }
	if decodeStrictJSON(raw, &auth) != nil || auth.Component != r.ComponentID || auth.Commit != os.Getenv("GITHUB_SHA") ||
		len(auth.Commit) != 40 || auth.Node == "" || auth.NodeUID == "" || auth.Group == "" {
		return errors.New("incomplete fleet policy binding")
	}
	if err := verifyReleaseCheckout(auth.Commit); err != nil {
		return err
	}
	policy, err := exec.Command("git", "show", "HEAD:deploy/environments/production/edge-fleet/policy.json").Output()
	if err != nil || fmt.Sprintf("sha256:%x", sha256.Sum256(policy)) != auth.PolicyDigest {
		return errors.New("fleet policy changed")
	}
	fields, err := decodeJSONObject(policy)
	if err != nil {
		return err
	}
	target := mapStringField(fields, "target")
	if target["revision"] != revision || target["repository"] != r.Artifact.Repository ||
		fields["namespace"] != r.Workload.Namespace || image != "" && image != target["repository"]+"@"+target["digest"] {
		return errors.New("release does not match the selected fleet artifact")
	}
	if err := exec.Command("git", "merge-base", "--is-ancestor", revision, "HEAD").Run(); err != nil {
		return errors.New("fleet artifact is outside the release ancestry")
	}
	raw, err = os.ReadFile(r.ManifestPath)
	if err != nil {
		return err
	}
	set, err := declarativerelease.DecodeResourceSet(bytes.NewReader(raw))
	if err != nil {
		return err
	}
	ds, err := set.Primary(r.Workload)
	if err != nil {
		return err
	}
	tpl := mapField(mapField(ds, "spec"), "template")
	spec := mapField(tpl, "spec")
	labels := mapStringField(mapField(tpl, "metadata"), "labels")
	if labels["app.kubernetes.io/component"] != r.ComponentID || labels["fugue.io/edge-node"] != auth.Node ||
		mapStringField(spec, "nodeSelector")["kubernetes.io/hostname"] != auth.Node || spec["hostNetwork"] == true ||
		stringValue(spec["nodeName"]) != "" || r.WorkerTarget != nil && (r.WorkerTarget.NodeUID != auth.NodeUID || r.WorkerTarget.Group != auth.Group) {
		return errors.New("fleet release is not bound to the admitted physical node")
	}
	for _, obj := range set.Items {
		meta := mapField(obj, "metadata")
		if meta["namespace"] != r.Workload.Namespace {
			return errors.New("cross-namespace fleet release")
		}
		switch obj["kind"] {
		case "DaemonSet":
			if meta["name"] != r.Workload.Name {
				return errors.New("multiple fleet workloads")
			}
		case "Service":
			if r.Workload.Container != "http3" || meta["name"] != r.Workload.Name && meta["name"] != r.Workload.Name+"-health" {
				return errors.New("unexpected fleet Service")
			}
		case "ServiceAccount":
			if r.Workload.Container != "edge-front" || meta["name"] != r.Workload.Name || obj["automountServiceAccountToken"] != false {
				return errors.New("unexpected fleet service account")
			}
		case "NetworkPolicy":
			if !strings.HasPrefix(stringValue(meta["name"]), r.Workload.Name) {
				return errors.New("unrelated fleet policy")
			}
		default:
			return errors.New("unexpected fleet resource kind")
		}
	}
	return nil
}
