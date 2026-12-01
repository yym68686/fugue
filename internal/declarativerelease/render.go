package declarativerelease

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
)

const maxWorkloadManifestBytes = 4 << 20

type RenderedManifests struct {
	Forward       []byte
	LKG           []byte
	ForwardDigest string
	LKGDigest     string
}

// BindGuardianLKG replaces the renderer-produced predecessor with the
// immutable manifest recorded for the currently stable release. Its code and
// provenance remain exact; an explicitly reviewed runtime resources binding
// may carry only container requests/limits from the forward configuration.
func BindGuardianLKG(plan Plan, componentID string, rendered RenderedManifests, exact []byte) (RenderedManifests, error) {
	return bindGuardianLKG(plan, componentID, rendered, exact, false)
}

// BindJournalRehomeLKG is used only after the native journal has authenticated
// the original archived release; standalone workers have no legacy delivery.
func BindJournalRehomeLKG(plan Plan, componentID string, rendered RenderedManifests, exact []byte) (RenderedManifests, error) {
	return bindGuardianLKG(plan, componentID, rendered, exact, true)
}

func bindGuardianLKG(plan Plan, componentID string, rendered RenderedManifests, exact []byte, journalRehome bool) (RenderedManifests, error) {
	if err := plan.ValidateBound(); err != nil {
		return RenderedManifests{}, err
	}
	release, err := releaseByID(plan, componentID)
	if err != nil {
		return RenderedManifests{}, err
	}
	if !guardianTransitionDelivery(release, journalRehome) || !release.ExpectedPreviousPresent {
		return RenderedManifests{}, errors.New("exact LKG binding is restricted to Guardian predecessor releases")
	}
	exact = bytes.TrimSpace(exact)
	lkg, err := DecodeResourceSet(bytes.NewReader(exact))
	if err != nil {
		return RenderedManifests{}, fmt.Errorf("decode exact Guardian LKG: %w", err)
	}
	canonical, err := CanonicalJSON(lkg)
	if err != nil || !bytes.Equal(canonical, exact) {
		return RenderedManifests{}, errors.New("exact Guardian LKG is not canonical")
	}
	forward, err := DecodeResourceSet(bytes.NewReader(rendered.Forward))
	if err != nil {
		return RenderedManifests{}, fmt.Errorf("decode Guardian forward resource set: %w", err)
	}
	if _, err := lkg.PredecessorPrimary(release.Workload); err != nil {
		return RenderedManifests{}, fmt.Errorf("validate exact Guardian LKG primary workload: %w", err)
	}
	if !lkgResourceIdentitiesSubset(forward, lkg) {
		return RenderedManifests{}, errors.New("exact Guardian LKG resource identities are not a subset of forward")
	}
	if err := applyRuntimeResourcesFromForward(&forward, &lkg, release.RuntimeResourcesFromForward); err != nil {
		return RenderedManifests{}, fmt.Errorf("apply Guardian rollback runtime resources: %w", err)
	}
	if err := validateImmutableResourceSetImages(lkg); err != nil {
		return RenderedManifests{}, fmt.Errorf("validate exact Guardian LKG images: %w", err)
	}
	if err := validateStampedLKGIdentity(lkg, release); err != nil {
		return RenderedManifests{}, err
	}
	bound, err := CanonicalJSON(lkg)
	if err != nil {
		return RenderedManifests{}, err
	}
	rendered.LKG = bound
	sum := sha256.Sum256(bound)
	rendered.LKGDigest = fmt.Sprintf("sha256:%x", sum)
	return rendered, nil
}

// BindEdgeCandidateForward records the exact stable production shape for an
// A/B Worker candidate: Front and the inactive slot carry the candidate
// artifact, while the current active slot remains the byte-exact LKG. The
// executor applies only the inactive slot before the authority CAS; Front is
// applied only after the independent canary has promoted that slot.
func BindEdgeCandidateForward(plan Plan, componentID, activeSlot string, rendered RenderedManifests) (RenderedManifests, error) {
	if err := plan.ValidateBound(); err != nil {
		return RenderedManifests{}, err
	}
	release, err := releaseByID(plan, componentID)
	if err != nil {
		return RenderedManifests{}, err
	}
	if release.Delivery == nil || release.Delivery.Writer != "guardian" || release.Transition == nil || release.Transition.EdgeGroupAB == nil ||
		(activeSlot != "a" && activeSlot != "b") {
		return RenderedManifests{}, errors.New("edge candidate forward binding is invalid")
	}
	forward, err := DecodeResourceSet(bytes.NewReader(rendered.Forward))
	if err != nil {
		return RenderedManifests{}, err
	}
	lkg, err := DecodeResourceSet(bytes.NewReader(rendered.LKG))
	if err != nil {
		return RenderedManifests{}, err
	}
	activeName := release.Transition.EdgeGroupAB.WorkerAName
	if activeSlot == "b" {
		activeName = release.Transition.EdgeGroupAB.WorkerBName
	}
	replaceNames := map[string]bool{activeName: true}
	lkgItems := map[string]map[string]any{}
	for _, item := range lkg.Items {
		metadata, _ := objectField(item, "metadata")
		name := stringField(metadata, "name")
		if replaceNames[name] {
			lkgItems[name] = item
			break
		}
	}
	if len(lkgItems) != len(replaceNames) {
		return RenderedManifests{}, errors.New("edge candidate LKG lacks the current active slot")
	}
	replaced := map[string]bool{}
	for index, item := range forward.Items {
		metadata, _ := objectField(item, "metadata")
		name := stringField(metadata, "name")
		if lkgItem := lkgItems[name]; lkgItem != nil {
			forward.Items[index] = deepCopyMap(lkgItem)
			replaced[name] = true
		}
	}
	if len(replaced) != len(replaceNames) {
		return RenderedManifests{}, errors.New("edge candidate forward lacks the current active slot")
	}
	encoded, err := CanonicalJSON(forward)
	if err != nil {
		return RenderedManifests{}, err
	}
	rendered.Forward = encoded
	sum := sha256.Sum256(encoded)
	rendered.ForwardDigest = fmt.Sprintf("sha256:%x", sum)
	return rendered, nil
}

func validateStampedLKGIdentity(set ResourceSet, release PlanRelease) error {
	edgeMixedLKG := release.Transition != nil && release.Transition.EdgeGroupAB != nil
	for _, item := range set.Items {
		metadata, err := objectField(item, "metadata")
		if err != nil {
			return err
		}
		annotations := ensureStringMap(metadata, "annotations")
		config := stringField(annotations, "fugue.pro/production-config-sha")
		if ((!edgeMixedLKG && config != release.ExpectedPreviousConfigSHA) || (edgeMixedLKG && !shaPattern.MatchString(config))) ||
			!digestPattern.MatchString(stringField(annotations, "fugue.pro/release-plan-digest")) ||
			!digestPattern.MatchString(stringField(annotations, "fugue.pro/artifact-receipt-digest")) {
			return errors.New("exact Guardian LKG provenance is invalid")
		}
	}
	targets := release.ArtifactTargets
	if len(targets) == 0 {
		targets = []ArtifactTarget{{
			APIVersion: release.Workload.APIVersion, Kind: release.Workload.Kind,
			Namespace: release.Workload.Namespace, Name: release.Workload.Name,
			Container: release.Workload.Container, ContainerType: "container",
		}}
	}
	wantImage := release.Artifact.Repository + "@" + release.ExpectedPreviousImageDigest
	edgeExpectedWorkers := 0
	seenWorkloads := make(map[string]struct{}, len(targets))
	for _, target := range targets {
		item, err := resourceSetTarget(&set, target)
		if err != nil {
			return err
		}
		image, err := workloadContainerImage(item, target.Container, target.ContainerType)
		if err != nil || (!edgeMixedLKG && image != wantImage) || (edgeMixedLKG && !strings.HasPrefix(image, release.Artifact.Repository+"@sha256:")) {
			return errors.New("exact Guardian LKG artifact identity is invalid")
		}
		key := target.APIVersion + "\x00" + target.Kind + "\x00" + target.Namespace + "\x00" + target.Name
		if _, exists := seenWorkloads[key]; exists {
			continue
		}
		seenWorkloads[key] = struct{}{}
		spec, err := objectField(item, "spec")
		if err != nil {
			return err
		}
		template, err := objectField(spec, "template")
		if err != nil {
			return err
		}
		templateMetadata, err := objectField(template, "metadata")
		if err != nil {
			return err
		}
		annotations := ensureStringMap(templateMetadata, "annotations")
		source := stringField(annotations, "fugue.pro/source-commit")
		oci := stringField(annotations, "fugue.pro/oci-revision")
		config := stringField(annotations, "fugue.pro/production-config-sha")
		expected := image == wantImage && source == release.ExpectedPreviousManifestSHA && oci == release.ExpectedPreviousOCIRevision && config == release.ExpectedPreviousConfigSHA
		if edgeMixedLKG && (target.Name == release.Transition.EdgeGroupAB.WorkerAName || target.Name == release.Transition.EdgeGroupAB.WorkerBName) && expected {
			edgeExpectedWorkers++
		}
		if (!edgeMixedLKG && !expected) || (edgeMixedLKG && target.Name == release.Transition.EdgeGroupAB.FrontName && !expected) ||
			(edgeMixedLKG && target.Name != release.Transition.EdgeGroupAB.FrontName && target.Name != release.Transition.EdgeGroupAB.WorkerAName && target.Name != release.Transition.EdgeGroupAB.WorkerBName && !expected) ||
			(edgeMixedLKG && (!shaPattern.MatchString(source) || !shaPattern.MatchString(oci) || !shaPattern.MatchString(config))) {
			return errors.New("exact Guardian LKG workload identity is invalid")
		}
	}
	if edgeMixedLKG && edgeExpectedWorkers != 1 && edgeExpectedWorkers != 2 {
		return errors.New("exact Guardian LKG must bind its current Worker and optional previous slot")
	}
	return nil
}

// RenderManifests creates digest-pinned forward and LKG resources from one
// reviewed base workload. It cannot add or remove Kubernetes objects and only
// writes release identity plus the selected container image.
func RenderManifests(plan Plan, componentID string, receipt ArtifactReceipt, manifest, lkgManifest io.Reader) (RenderedManifests, error) {
	if err := plan.ValidateBound(); err != nil {
		return RenderedManifests{}, err
	}
	if _, err := DecodeArtifactReceipt(bytes.NewReader(mustCanonical(receipt))); err != nil {
		return RenderedManifests{}, err
	}
	var release *PlanRelease
	for index := range plan.Releases {
		if plan.Releases[index].ComponentID == componentID {
			release = &plan.Releases[index]
			break
		}
	}
	if release == nil || receipt.Component != componentID || receipt.ConfigSHA != plan.HeadSHA ||
		receipt.PlanDigest != plan.PlanDigest || receipt.IntentDigest != release.IntentDigest ||
		receipt.Repository != release.Artifact.Repository {
		return RenderedManifests{}, errors.New("artifact receipt is not bound to selected release")
	}
	base, err := DecodeResourceSet(manifest)
	if err != nil {
		return RenderedManifests{}, err
	}
	if _, err := base.Primary(release.Workload); err != nil {
		return RenderedManifests{}, err
	}
	forward := deepCopyResourceSet(base)
	lkg := ResourceSet{APIVersion: ResourceSetAPIVersion, Kind: ResourceSetKind}
	if err := patchResourceSet(&forward, *release, receipt.Repository+"@"+receipt.TopDigest, plan.HeadSHA, plan.HeadSHA, plan.HeadSHA, plan.PlanDigest, receipt.ReceiptDigest, true); err != nil {
		return RenderedManifests{}, err
	}
	if err := validateImmutableResourceSetImages(forward); err != nil {
		return RenderedManifests{}, fmt.Errorf("validate forward images: %w", err)
	}
	if release.ExpectedPreviousPresent {
		if lkgManifest == nil {
			return RenderedManifests{}, errors.New("declared predecessor requires an explicit LKG resource set")
		}
		lkg, err = DecodeResourceSet(lkgManifest)
		if err != nil {
			return RenderedManifests{}, fmt.Errorf("decode LKG resource set: %w", err)
		}
		if _, err := lkg.PredecessorPrimary(release.Workload); err != nil {
			return RenderedManifests{}, fmt.Errorf("validate LKG primary workload: %w", err)
		}
		if !lkgResourceIdentitiesSubset(forward, lkg) {
			return RenderedManifests{}, errors.New("LKG resource identities are not a subset of forward")
		}
		if err := patchResourceSet(&lkg, *release, receipt.Repository+"@"+release.ExpectedPreviousImageDigest, release.ExpectedPreviousConfigSHA, release.ExpectedPreviousManifestSHA, release.ExpectedPreviousOCIRevision, plan.PlanDigest, receipt.ReceiptDigest, false); err != nil {
			return RenderedManifests{}, err
		}
		if err := applyRuntimeResourcesFromForward(&forward, &lkg, release.RuntimeResourcesFromForward); err != nil {
			return RenderedManifests{}, fmt.Errorf("apply rollback runtime resources: %w", err)
		}
		if err := validateImmutableResourceSetImages(lkg); err != nil {
			return RenderedManifests{}, fmt.Errorf("validate LKG images: %w", err)
		}
	}
	forwardBytes, err := CanonicalJSON(forward)
	if err != nil {
		return RenderedManifests{}, err
	}
	lkgBytes, err := CanonicalJSON(lkg)
	if err != nil {
		return RenderedManifests{}, err
	}
	forwardDigest := sha256.Sum256(forwardBytes)
	lkgDigest := sha256.Sum256(lkgBytes)
	return RenderedManifests{
		Forward: forwardBytes, LKG: lkgBytes,
		ForwardDigest: fmt.Sprintf("sha256:%x", forwardDigest),
		LKGDigest:     fmt.Sprintf("sha256:%x", lkgDigest),
	}, nil
}

func workloadContainerObject(workload map[string]any, name, containerType string) (map[string]any, error) {
	spec, err := objectField(workload, "spec")
	if err != nil {
		return nil, err
	}
	template, err := objectField(spec, "template")
	if err != nil {
		return nil, err
	}
	templateSpec, err := objectField(template, "spec")
	if err != nil {
		return nil, err
	}
	field := "containers"
	if containerType == "init-container" {
		field = "initContainers"
	}
	containers, ok := templateSpec[field].([]any)
	if !ok {
		return nil, fmt.Errorf("bootstrap LKG %s are invalid", field)
	}
	var selected map[string]any
	for _, raw := range containers {
		container, ok := raw.(map[string]any)
		if !ok {
			return nil, errors.New("bootstrap LKG container is invalid")
		}
		if stringField(container, "name") == name {
			if selected != nil {
				return nil, errors.New("bootstrap LKG container is ambiguous")
			}
			selected = container
		}
	}
	if selected == nil {
		return nil, errors.New("bootstrap LKG container is absent")
	}
	return selected, nil
}

func workloadContainerImage(workload map[string]any, name, containerType string) (string, error) {
	container, err := workloadContainerObject(workload, name, containerType)
	if err != nil {
		return "", err
	}
	image := stringField(container, "image")
	if image == "" {
		return "", errors.New("bootstrap LKG container image is absent")
	}
	return image, nil
}

func applyRuntimeResourcesFromForward(forward, lkg *ResourceSet, targets []RuntimeResourceTarget) error {
	if len(targets) == 0 {
		return nil
	}
	for _, target := range targets {
		artifactTarget := ArtifactTarget{APIVersion: target.APIVersion, Kind: target.Kind, Namespace: target.Namespace, Name: target.Name, Container: target.Container, ContainerType: target.ContainerType}
		forwardWorkload, err := resourceSetTarget(forward, artifactTarget)
		if err != nil {
			return fmt.Errorf("forward %s/%s: %w", target.Kind, target.Name, err)
		}
		lkgWorkload, err := resourceSetTarget(lkg, artifactTarget)
		if err != nil {
			return fmt.Errorf("LKG %s/%s: %w", target.Kind, target.Name, err)
		}
		forwardContainer, err := workloadContainerObject(forwardWorkload, target.Container, target.ContainerType)
		if err != nil {
			return fmt.Errorf("forward container %s: %w", target.Container, err)
		}
		resources, ok := forwardContainer["resources"].(map[string]any)
		if !ok || resources == nil {
			return fmt.Errorf("forward container %s has no resources object", target.Container)
		}
		lkgContainer, err := workloadContainerObject(lkgWorkload, target.Container, target.ContainerType)
		if err != nil {
			return fmt.Errorf("LKG container %s: %w", target.Container, err)
		}
		lkgContainer["resources"] = deepCopyMap(resources)
	}
	return nil
}

func validateImmutableResourceSetImages(set ResourceSet) error {
	for _, item := range set.Items {
		identity, err := resourceIdentity(item)
		if err != nil {
			return err
		}
		if identity.Kind != "Deployment" && identity.Kind != "DaemonSet" && identity.Kind != "Job" {
			continue
		}
		spec, err := objectField(item, "spec")
		if err != nil {
			return err
		}
		template, err := objectField(spec, "template")
		if err != nil {
			return err
		}
		podSpec, err := objectField(template, "spec")
		if err != nil {
			return err
		}
		for _, field := range []string{"initContainers", "containers"} {
			containers, _ := podSpec[field].([]any)
			for _, raw := range containers {
				container, ok := raw.(map[string]any)
				if !ok {
					return fmt.Errorf("%s/%s %s is invalid", identity.Kind, identity.Name, field)
				}
				name, _ := container["name"].(string)
				image, _ := container["image"].(string)
				if !immutableImageRef(image) {
					return fmt.Errorf("%s/%s container %q is not pinned to a nonzero immutable digest", identity.Kind, identity.Name, name)
				}
			}
		}
	}
	return nil
}

func immutableImageRef(value string) bool {
	separator := strings.LastIndex(value, "@")
	if separator < 1 || !repositoryPattern.MatchString(value[:separator]) || !digestPattern.MatchString(value[separator+1:]) {
		return false
	}
	return value[separator+1:] != "sha256:"+strings.Repeat("0", 64) && !strings.HasPrefix(value, "registry.invalid/")
}

func lkgResourceIdentitiesSubset(forward, lkg ResourceSet) bool {
	if len(lkg.Items) > len(forward.Items) {
		return false
	}
	forwardIdentities := make(map[ResourceIdentity]struct{}, len(forward.Items))
	for _, item := range forward.Items {
		identity, err := resourceIdentity(item)
		if err != nil {
			return false
		}
		forwardIdentities[identity] = struct{}{}
	}
	for _, item := range lkg.Items {
		identity, err := resourceIdentity(item)
		if err != nil {
			return false
		}
		if _, exists := forwardIdentities[identity]; !exists {
			return false
		}
	}
	return true
}

// RenderLegacyRollbackFromVerifiedForward reproduces the direct renderer's
// rollback metadata from a sealed predecessor. It does not use a Git checkout
// or carry runtime overrides from a new deployment into the predecessor.
func RenderLegacyRollbackFromVerifiedForward(release PlanRelease, current ExecutionPlan, predecessor []byte) ([]byte, error) {
	if !release.ExpectedPreviousPresent || release.Delivery != nil ||
		release.Workload.Kind != "Deployment" || release.Workload.APIVersion != "apps/v1" || release.Transition != nil ||
		len(release.RuntimeResourcesFromForward) != 0 || release.Workload.NodeParticipation != "" {
		return nil, errors.New("cannot reconstruct rollback for this direct release")
	}
	lkg, err := DecodeResourceSet(bytes.NewReader(predecessor))
	if err != nil {
		return nil, err
	}
	if err := validateStampedLKGIdentity(lkg, release); err != nil {
		return nil, err
	}
	if err := patchResourceSet(&lkg, release, current.LKG.ImageRef, current.LKG.ConfigSHA, current.LKG.ManifestSHA,
		current.LKG.OCIRevision, current.ReleasePlanDigest, current.ArtifactDigest, false); err != nil {
		return nil, err
	}
	return CanonicalJSON(lkg)
}

func mustCanonical(value any) []byte {
	encoded, err := CanonicalJSON(value)
	if err != nil {
		panic(err)
	}
	return encoded
}

func patchResourceSet(set *ResourceSet, release PlanRelease, image, configSHA, manifestSHA, ociRevision, planDigest, receiptDigest string, bindPodArtifactProvenance bool) error {
	var err error
	if bindPodArtifactProvenance {
		_, err = set.Primary(release.Workload)
	} else {
		_, err = set.PredecessorPrimary(release.Workload)
	}
	if err != nil {
		return err
	}
	for _, item := range set.Items {
		metadata, metadataErr := objectField(item, "metadata")
		if metadataErr != nil {
			return metadataErr
		}
		annotations := ensureStringMap(metadata, "annotations")
		annotations["fugue.pro/production-config-sha"] = configSHA
		annotations["fugue.pro/release-plan-digest"] = planDigest
		annotations["fugue.pro/artifact-receipt-digest"] = receiptDigest
	}
	targets := release.ArtifactTargets
	if len(targets) == 0 {
		targets = []ArtifactTarget{{
			APIVersion: release.Workload.APIVersion, Kind: release.Workload.Kind,
			Namespace: release.Workload.Namespace, Name: release.Workload.Name,
			Container: release.Workload.Container, ContainerType: "container",
		}}
	}
	patchedWorkloads := make(map[string]struct{})
	for _, target := range targets {
		item, err := resourceSetTarget(set, target)
		if err != nil {
			return err
		}
		workloadKey := target.APIVersion + "\x00" + target.Kind + "\x00" + target.Namespace + "\x00" + target.Name
		if _, exists := patchedWorkloads[workloadKey]; !exists {
			if err := patchWorkloadIdentity(item, configSHA, manifestSHA, ociRevision, planDigest, receiptDigest, image, bindPodArtifactProvenance); err != nil {
				return err
			}
			patchedWorkloads[workloadKey] = struct{}{}
		}
		if err := patchWorkloadContainer(item, target, image); err != nil {
			return err
		}
	}
	return nil
}

func patchWorkloadIdentity(value map[string]any, configSHA, manifestSHA, ociRevision, planDigest, receiptDigest, image string, bindPodArtifactProvenance bool) error {
	metadata, err := objectField(value, "metadata")
	if err != nil {
		return err
	}
	annotations := ensureStringMap(metadata, "annotations")
	annotations["fugue.pro/production-config-sha"] = configSHA
	annotations["fugue.pro/release-plan-digest"] = planDigest
	annotations["fugue.pro/artifact-receipt-digest"] = receiptDigest
	spec, err := objectField(value, "spec")
	if err != nil {
		return err
	}
	template, err := objectField(spec, "template")
	if err != nil {
		return err
	}
	templateMetadata, err := objectField(template, "metadata")
	if err != nil {
		return err
	}
	templateAnnotations := ensureStringMap(templateMetadata, "annotations")
	templateAnnotations["fugue.pro/source-commit"] = manifestSHA
	templateAnnotations["fugue.pro/oci-revision"] = ociRevision
	templateAnnotations["fugue.pro/production-config-sha"] = configSHA
	if bindPodArtifactProvenance {
		templateAnnotations["fugue.pro/release-plan-digest"] = planDigest
		templateAnnotations["fugue.pro/artifact-receipt-digest"] = receiptDigest
		templateAnnotations["fugue.pro/artifact-image"] = image
	} else {
		// Git templates can retain receipt annotations from an older release.
		// They do not attest the reconstructed predecessor. Its exact image,
		// source commit and OCI revision remain bound above and on containers;
		// only the independently generated receipt hints must be omitted.
		delete(templateAnnotations, "fugue.pro/release-plan-digest")
		delete(templateAnnotations, "fugue.pro/artifact-receipt-digest")
		delete(templateAnnotations, "fugue.pro/artifact-image")
	}
	return nil
}

func patchWorkloadContainer(value map[string]any, target ArtifactTarget, image string) error {
	spec, err := objectField(value, "spec")
	if err != nil {
		return err
	}
	template, err := objectField(spec, "template")
	if err != nil {
		return err
	}
	templateSpec, err := objectField(template, "spec")
	if err != nil {
		return err
	}
	field := "containers"
	if target.ContainerType == "init-container" {
		field = "initContainers"
	}
	containers, ok := templateSpec[field].([]any)
	if !ok || len(containers) == 0 {
		return fmt.Errorf("artifact target %s are invalid", field)
	}
	matches := 0
	for _, item := range containers {
		container, ok := item.(map[string]any)
		if !ok {
			return errors.New("artifact target container is not an object")
		}
		if stringField(container, "name") != target.Container {
			continue
		}
		container["image"] = image
		matches++
	}
	if matches != 1 {
		return fmt.Errorf("workload manifest must contain exactly one %q %s", target.Container, target.ContainerType)
	}
	return nil
}

func resourceSetTarget(set *ResourceSet, target ArtifactTarget) (map[string]any, error) {
	for _, item := range set.Items {
		identity, err := resourceIdentity(item)
		if err != nil {
			return nil, err
		}
		if identity.APIVersion == target.APIVersion && identity.Kind == target.Kind &&
			identity.Namespace == target.Namespace && identity.Name == target.Name {
			return item, nil
		}
	}
	return nil, fmt.Errorf("artifact target workload %s/%s is absent from resource set", target.Kind, target.Name)
}

func objectField(value map[string]any, name string) (map[string]any, error) {
	field, ok := value[name].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("workload manifest field %s is not an object", name)
	}
	return field, nil
}

func stringField(value map[string]any, name string) string {
	field, _ := value[name].(string)
	return field
}

func ensureStringMap(value map[string]any, name string) map[string]any {
	if existing, ok := value[name].(map[string]any); ok {
		return existing
	}
	created := make(map[string]any)
	value[name] = created
	return created
}

func deepCopyMap(value map[string]any) map[string]any {
	encoded, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	var copied map[string]any
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	if err := decoder.Decode(&copied); err != nil {
		panic(err)
	}
	return copied
}

func deepCopyResourceSet(value ResourceSet) ResourceSet {
	encoded, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	var copied ResourceSet
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	if err := decoder.Decode(&copied); err != nil {
		panic(err)
	}
	return copied
}
