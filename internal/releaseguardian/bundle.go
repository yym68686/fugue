package releaseguardian

import (
	"bytes"
	"errors"
	"fmt"
	"sort"
	"strings"

	"fugue/internal/declarativerelease"
)

var executionFileNames = []string{
	"artifact-receipt.json",
	"execution-plan.json",
	"forward.json",
	"lkg.json",
	"release-plan.json",
}

// ExecutionBundle is the byte-exact, prewrite plan produced by CI and
// consumed by the in-cluster Guardian. It contains no credentials and no
// executable hook.
type ExecutionBundle struct {
	Plan     declarativerelease.Plan
	Artifact declarativerelease.ArtifactReceipt
	Prepared declarativerelease.ExecutionPlan
	Release  declarativerelease.PlanRelease
	Forward  []byte
	LKG      []byte
	Files    map[string][]byte
}

func DecodeExecutionBundle(files map[string][]byte, key Key) (ExecutionBundle, error) {
	return decodeExecutionBundle(files, key, nil, false)
}

// decodeRegistryRehomeExecutionBundle is deliberately separate from legacy
// Guardian delivery. The journal subsequently authenticates the exact archive,
// scope, health contract, approval and write fence before executing it.
func decodeRegistryRehomeExecutionBundle(files map[string][]byte, key Key, retained *declarativerelease.TargetIdentity) (ExecutionBundle, error) {
	return decodeExecutionBundle(files, key, retained, true)
}

func decodeExecutionBundle(files map[string][]byte, key Key, retained *declarativerelease.TargetIdentity, journalRehome bool) (ExecutionBundle, error) {
	// An imported registry baseline uses its original mirror proof in place
	// of an artifact receipt issued for a normal native release.
	names := executionFileNames
	if retained != nil && len(files) == len(names)-1 {
		names = names[1:]
	}
	if key.Validate() != nil || len(files) != len(names) {
		return ExecutionBundle{}, errors.New("Guardian execution bundle inventory is invalid")
	}
	got := make([]string, 0, len(files))
	canonical := make(map[string][]byte, len(files))
	for name, value := range files {
		got = append(got, name)
		trimmed := bytes.TrimSpace(value)
		if len(trimmed) == 0 || len(trimmed) > 4<<20 || strings.ContainsRune(name, '\x00') {
			return ExecutionBundle{}, fmt.Errorf("Guardian execution file %q is invalid", name)
		}
		canonical[name] = append([]byte(nil), trimmed...)
	}
	sort.Strings(got)
	if strings.Join(got, "\n") != strings.Join(names, "\n") {
		return ExecutionBundle{}, errors.New("Guardian execution bundle file set is invalid")
	}
	plan, err := declarativerelease.DecodePlan(bytes.NewReader(canonical["release-plan.json"]))
	if err != nil {
		return ExecutionBundle{}, err
	}
	release, found := releaseForComponent(plan, key.Component)
	privateWorker := journalRehome && privateRegistryRehomeWorker(key.Component)
	if !found || (privateWorker && (release.Delivery != nil || release.Workload.Replicas != 1)) ||
		(!privateWorker && (release.Delivery == nil || release.Delivery.Writer != "guardian" || release.Delivery.Group != key.Group)) {
		return ExecutionBundle{}, errors.New("Guardian execution plan delivery binding is invalid")
	}
	var artifact declarativerelease.ArtifactReceipt
	if raw := canonical["artifact-receipt.json"]; raw != nil {
		artifact, err = declarativerelease.DecodeArtifactReceipt(bytes.NewReader(raw))
		if err != nil {
			return ExecutionBundle{}, err
		}
	}
	var prepared declarativerelease.ExecutionPlan
	execution := bytes.NewReader(canonical["execution-plan.json"])
	if journalRehome {
		prepared, err = declarativerelease.DecodeJournalRehomeExecutionPlan(execution, plan, canonical["forward.json"], canonical["lkg.json"], retained)
	} else if retained == nil {
		prepared, err = declarativerelease.DecodeRecordedExecutionPlan(execution, plan, canonical["forward.json"], canonical["lkg.json"])
	} else {
		prepared, err = declarativerelease.DecodeRetainedGuardianRollback(execution, plan, canonical["forward.json"], canonical["lkg.json"], *retained)
	}
	if err != nil {
		return ExecutionBundle{}, err
	}
	if prepared.Component != release.ComponentID || prepared.ConfigSHA != plan.HeadSHA ||
		(artifact != (declarativerelease.ArtifactReceipt{}) && (artifact.Component != prepared.Component || artifact.ConfigSHA != prepared.ConfigSHA ||
			artifact.ReceiptDigest != prepared.ArtifactDigest || artifact.ImmutableRef != prepared.Forward.ImageRef)) {
		return ExecutionBundle{}, errors.New("Guardian execution bundle artifact binding is invalid")
	}
	return ExecutionBundle{
		Plan: plan, Artifact: artifact, Prepared: prepared, Release: release,
		Forward: canonical["forward.json"], LKG: canonical["lkg.json"], Files: canonical,
	}, nil
}

func releaseForComponent(plan declarativerelease.Plan, component string) (declarativerelease.PlanRelease, bool) {
	for _, release := range plan.Releases {
		if release.ComponentID == component {
			return release, true
		}
	}
	return declarativerelease.PlanRelease{}, false
}

func (bundle ExecutionBundle) ReleaseRecord(key Key, lkgRecordDigest string) (ReleaseRecord, error) {
	if !digestPattern.MatchString(lkgRecordDigest) {
		return ReleaseRecord{}, errors.New("Guardian LKG record digest is invalid")
	}
	healthRaw, err := declarativerelease.CanonicalJSON(bundle.Release.Health)
	if err != nil {
		return ReleaseRecord{}, err
	}
	_, image, _ := strings.Cut(bundle.Prepared.Forward.ImageRef, "@")
	return NewReleaseRecord(
		key,
		bundle.Prepared.ConfigSHA,
		image,
		digest(bundle.Forward),
		lkgRecordDigest,
		digest(healthRaw),
	)
}

func executionFilesFromStrings(data map[string]string) (map[string][]byte, error) {
	files := make(map[string][]byte, len(executionFileNames))
	for _, name := range executionFileNames {
		value, exists := data[name]
		if !exists {
			return nil, fmt.Errorf("Guardian record lacks %q", name)
		}
		files[name] = []byte(value)
	}
	return files, nil
}
