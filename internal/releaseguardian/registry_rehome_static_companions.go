package releaseguardian

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"fugue/internal/declarativerelease"
	"k8s.io/client-go/kubernetes"
)

// RegistryRehomeStaticCompanions is the read-only inventory sealed by the
// original registry rehome and the successor's prewrite CAS. In particular,
// the successor is not authorized to update an RBAC declaration just because
// it appears in both of its submitted manifests.
type RegistryRehomeStaticCompanions struct {
	services []NativeStaticService
	review   RegistryRehomeReview
	archive  verifiedReleaseRecoveryArchive
}

func (c RegistryRehomeStaticCompanions) Contains(id declarativerelease.ResourceIdentity) bool {
	return slices.ContainsFunc(c.services, func(s NativeStaticService) bool {
		return s.Declaration.Identity == id
	}) || slices.ContainsFunc(c.review.Draft.RBAC, func(r RegistryRehomeCompanion) bool {
		return r.Identity == id
	})
}

// Verify reads the original sealed declarations, not the candidate's new
// provenance stamps, and verifies that the permanent permissions freeze
// and the exact original RBAC identities remain in effect.
func (c RegistryRehomeStaticCompanions) Verify(ctx context.Context, client kubernetes.Interface) error {
	if client == nil || c.archive.report.ArchiveDigest == "" || c.archive.report.ArchiveDigest != c.review.Draft.ArchiveDigest {
		return errors.New("registry rehome companions require an enrolled reader and sealed recovery archive")
	}
	if err := VerifyNativeStaticServices(ctx, client.CoreV1(), c.archive.forward.forward, c.services); err != nil {
		return err
	}
	return verifyFrozenRegistryRehomeCompanions(ctx, client, c.review, c.archive)
}

func (v VerifiedRegistryRehomeBaseline) bindStaticCompanions(prepared declarativerelease.ExecutionPlan, forward, rollback []byte) (RegistryRehomeStaticCompanions, error) {
	var none RegistryRehomeStaticCompanions
	if v.verified.report.BundleDigest == "" || v.verified.report.BundleDigest != v.Baseline.RecoveryBundle {
		return none, errors.New("registry rehome companions require a verified recovery root")
	}
	review, err := InspectRegistryRehomeSubmission(v.verified.bundle.Review)
	if err != nil {
		return none, err
	}
	return bindRegistryRehomeStaticCompanions(v.Baseline.Workload, review, v.verified.archive, prepared, forward, rollback)
}

func bindRegistryRehomeStaticCompanions(workload declarativerelease.ResourceIdentity, review RegistryRehomeReview,
	archive verifiedReleaseRecoveryArchive, prepared declarativerelease.ExecutionPlan, forward, rollback []byte) (RegistryRehomeStaticCompanions, error) {
	var none RegistryRehomeStaticCompanions
	if archive.report.ArchiveDigest == "" || archive.report.ArchiveDigest != review.Draft.ArchiveDigest ||
		review.Draft.Workload != workload || len(review.Draft.Services) != len(review.Source.Services) || len(review.Draft.RBAC) != len(review.Source.RBAC) {
		return none, errors.New("registry rehome companion inventory differs from its reviewed source")
	}
	wanted := make(map[declarativerelease.ResourceIdentity]RegistryRehomeCompanion)
	for _, decl := range append(slices.Clone(review.Draft.Services), review.Draft.RBAC...) {
		if _, exists := wanted[decl.Identity]; exists || !digestPattern.MatchString(decl.ShapeDigest) {
			return none, errors.New("registry rehome companion declaration is ambiguous")
		}
		wanted[decl.Identity] = decl
	}
	// Both versions must preserve the originally reviewed inventory and shape.
	// The Deployment alone is writable; this does not extend the generic
	// native release lane to permission resources.
	for _, version := range []struct {
		raw    []byte
		target declarativerelease.TargetIdentity
	}{{forward, prepared.Forward}, {rollback, prepared.LKG}} {
		ids, err := declarativerelease.ResourceSetIdentities(version.raw)
		if err != nil || len(ids) != len(wanted)+1 {
			return none, errors.Join(errors.New("registry rehome successor changes its sealed resource inventory"), err)
		}
		deployment, err := declarativerelease.ResourceSetItem(version.raw, workload)
		if err != nil {
			return none, err
		}
		if err := verifyNativeDeploymentImageObject(deployment, version.target); err != nil {
			return none, err
		}
		for _, id := range ids {
			if id == workload {
				continue
			}
			item, err := declarativerelease.ResourceSetItem(version.raw, id)
			if err != nil {
				return none, err
			}
			actual, err := registryRehomeCompanionShape(item, id, workload.Namespace)
			if expected, ok := wanted[id]; err != nil || !ok || actual != expected {
				return none, errors.Join(fmt.Errorf("registry rehome successor changes sealed companion %s %s", id.Kind, id.Name), err)
			}
		}
	}
	pre := prepared.Prewrite
	if pre.Primary != workload || !pre.Present || pre.UID != review.Source.Deployment.UID || pre.ResourceVersion == "" || len(pre.Resources) != len(wanted)+1 {
		return none, errors.New("registry rehome successor lacks its complete reviewed prewrite inventory")
	}
	observed := make(map[declarativerelease.ResourceIdentity]declarativerelease.ResourceObservation, len(pre.Resources))
	for _, obj := range pre.Resources {
		if _, duplicate := observed[obj.Identity]; duplicate || !obj.Present || obj.UID == "" || obj.ResourceVersion == "" || obj.Generation < 0 {
			return none, errors.New("registry rehome successor prewrite contains a missing or ambiguous resource")
		}
		observed[obj.Identity] = obj
	}
	if dep := observed[workload]; dep.UID != pre.UID || dep.ResourceVersion != pre.ResourceVersion || dep.Generation != pre.Generation {
		return none, errors.New("registry rehome successor lacks the exact Deployment CAS")
	}
	bound := RegistryRehomeStaticCompanions{review: review, archive: archive}
	for i, decl := range review.Draft.Services {
		source, obj := review.Source.Services[i], observed[decl.Identity]
		if source.Declaration != decl || source.Live.UID != obj.UID || obj.UID == "" || obj.Identity != decl.Identity {
			return none, errors.New("registry rehome successor Service differs from the reviewed identity")
		}
		bound.services = append(bound.services, NativeStaticService{Declaration: decl, Prewrite: obj})
	}
	for i, decl := range review.Draft.RBAC {
		source, obj := review.Source.RBAC[i], observed[decl.Identity]
		if source.Declaration != decl || source.Live.Identity != decl.Identity || obj.Identity != decl.Identity || obj.UID == "" ||
			obj.UID != source.Live.UID || obj.ResourceVersion != source.ResourceVersion || obj.Generation != source.Live.Generation {
			return none, errors.New("registry rehome successor permissions differ from the original frozen CAS")
		}
	}
	return bound, nil
}
