package releaseguardian

import (
	"cmp"
	"errors"
	"slices"
	"strings"

	"fugue/internal/declarativerelease"
	rbacv1 "k8s.io/api/rbac/v1"
)

// RegistryRehomeObserverRead is a single, named Kubernetes authorizer
// request. An empty namespace means a cluster-scoped object.
type RegistryRehomeObserverRead struct {
	Namespace string `json:"namespace"`
	APIGroup  string `json:"apiGroup"`
	Resource  string `json:"resource"`
	Name      string `json:"name"`
	Verb      string `json:"verb"`
}

type RegistryRehomeObserverPlan struct {
	ArchiveDigest string                       `json:"archiveDigest"`
	Key           Key                          `json:"key"`
	Reads         []RegistryRehomeObserverRead `json:"reads"`
}

// PlanRegistryRehomeSourceReads computes exact privileges for a source
// review, not for discovery, admission, or execution. An optional legacy
// Guardian alias digest must come from the separately observed desired
// pointer. The live source review still validates that alias before using it.
func PlanRegistryRehomeSourceReads(raw []byte, pin, group, legacyAlias string) (RegistryRehomeObserverPlan, error) {
	archive, err := readReleaseRecoveryArchive(raw, pin)
	if err != nil {
		return RegistryRehomeObserverPlan{}, err
	}
	key, workload, err := registryRehomeSourceIdentity(archive, group)
	if err != nil {
		return RegistryRehomeObserverPlan{}, err
	}
	pair := archive.report.Pair
	result := RegistryRehomeObserverPlan{ArchiveDigest: pin, Key: key}
	add := func(namespace, group, resource, name string) {
		result.Reads = append(result.Reads, RegistryRehomeObserverRead{namespace, group, resource, name, "get"})
	}
	for _, name := range []string{pair.Pointer.Name, pair.Forward.Record.Name, pair.Rollback.Record.Name, desiredName(key)} {
		add(pair.Namespace, "", "configmaps", name)
	}
	if legacyAlias != "" {
		if !digestPattern.MatchString(legacyAlias) {
			return RegistryRehomeObserverPlan{}, errors.New("registry rehome observer needs an exact legacy Guardian alias digest")
		}
		stable, _, err := canonicalStableReleaseRecord(key, archive.forward.files)
		if err != nil {
			return RegistryRehomeObserverPlan{}, err
		}
		if legacyAlias != stable.RecordDigest {
			add(pair.Namespace, "", "configmaps", releaseRecordName(key, legacyAlias))
			add(pair.Namespace, "", "configmaps", statusName(key))
		}
	}
	add(workload.Namespace, "apps", "deployments", workload.Name)
	ids, err := declarativerelease.ResourceSetIdentities(archive.forward.forward)
	if err != nil || len(ids) < 1 || len(ids) > 32 || !slices.Contains(ids, workload) {
		return RegistryRehomeObserverPlan{}, errors.Join(errors.New("registry rehome observer requires a bounded sealed Deployment resource set"), err)
	}
	for _, id := range ids {
		if id == workload {
			continue
		}
		switch {
		case registryRehomeServiceIdentity(id, workload.Namespace):
			add(id.Namespace, "", "services", id.Name)
		case registryRehomeRBACIdentity(id):
			group := rbacv1.GroupName
			if id.Kind == "ServiceAccount" {
				group = ""
			}
			add(id.Namespace, group, strings.ToLower(id.Kind)+"s", id.Name)
		default:
			return RegistryRehomeObserverPlan{}, errors.New("registry rehome observer cannot include an unsupported companion")
		}
	}
	slices.SortFunc(result.Reads, func(a, b RegistryRehomeObserverRead) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.APIGroup, b.APIGroup),
			cmp.Compare(a.Resource, b.Resource), cmp.Compare(a.Name, b.Name))
	})
	return result, nil
}
