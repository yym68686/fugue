package releaseguardian

import (
	"slices"
	"testing"

	"fugue/internal/declarativerelease"
)

func TestRegistryRehomeSuccessorPrewriteBindsStaticPermissionsByFullIdentity(t *testing.T) {
	workload := declarativerelease.ResourceIdentity{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "fixture-system", Name: "fixture-worker"}
	service := declarativerelease.ResourceIdentity{APIVersion: "v1", Kind: "Service", Namespace: workload.Namespace, Name: "fixture-service"}
	workerRole := declarativerelease.ResourceIdentity{APIVersion: registryRehomeRBACVersion, Kind: "Role", Namespace: workload.Namespace, Name: "fixture-role"}
	storageRole := workerRole
	storageRole.Namespace = "fixture-storage"
	baseline := RegistryRehomeBaseline{Workload: workload, Current: RegistryRehomeBaselineArtifact{Target: declarativerelease.TargetIdentity{
		Present: true, ImageRef: "registry.example.test/worker@" + testDigest, ConfigSHA: testSHA,
		OCIRevision: testSHA, ManifestSHA: testSHA,
	}}}
	placement := rehomePlacement{Deployment: RecoveryRecordRef{Name: workload.Name, UID: "workload-uid", ResourceVersion: "100"}, Generation: 3,
		Pods:     []NativeServingPod{{UID: "pod-uid"}},
		Services: []RecoveryRecordRef{{Name: service.Name, UID: "service-uid", ResourceVersion: "101"}},
	}
	for i, id := range []declarativerelease.ResourceIdentity{workerRole, storageRole} {
		placement.RBAC = append(placement.RBAC, RegistryRehomeObservedCompanion{
			Live:            RegistryRehomeObservedObject{Identity: id, UID: []string{"worker-role-uid", "storage-role-uid"}[i], SpecDigest: testDigest},
			ResourceVersion: "103", Declaration: RegistryRehomeCompanion{Identity: id, ShapeDigest: otherDigest},
		})
	}
	pre := declarativerelease.Observation{
		Present: true, Primary: workload, UID: placement.Deployment.UID, ResourceVersion: placement.Deployment.ResourceVersion,
		Generation: placement.Generation, ObservedGeneration: placement.Generation,
		ImageRef: baseline.Current.Target.ImageRef, ConfigSHA: testSHA, OCIRevision: testSHA, ManifestSHA: testSHA,
		Desired: 1, Ready: 1, Updated: 1, Available: 1,
		Resources: []declarativerelease.ResourceObservation{
			{Identity: workload, Present: true, UID: placement.Deployment.UID, ResourceVersion: placement.Deployment.ResourceVersion, Generation: placement.Generation},
			{Identity: service, Present: true, UID: placement.Services[0].UID, ResourceVersion: placement.Services[0].ResourceVersion},
		},
	}
	for _, companion := range placement.RBAC {
		pre.Resources = append(pre.Resources, declarativerelease.ResourceObservation{Identity: companion.Live.Identity,
			Present: true, UID: companion.Live.UID, ResourceVersion: companion.ResourceVersion, Generation: companion.Live.Generation})
	}
	companions := []declarativerelease.ResourceIdentity{workerRole, storageRole, service}
	if err := checkRegistryRehomeSuccessorPrewrite(pre, baseline, placement, companions); err != nil {
		t.Fatalf("exact permission-bearing prewrite rejected: %v", err)
	}
	for _, tc := range []struct {
		name   string
		mutate func(*declarativerelease.Observation, *rehomePlacement, *[]declarativerelease.ResourceIdentity)
	}{
		{"wrong cross-namespace identity", func(p *declarativerelease.Observation, _ *rehomePlacement, _ *[]declarativerelease.ResourceIdentity) {
			p.Resources[3].Identity = workerRole
		}},
		{"missing permission observation", func(_ *declarativerelease.Observation, l *rehomePlacement, _ *[]declarativerelease.ResourceIdentity) {
			l.RBAC = l.RBAC[:1]
		}},
		{"different resourceVersion", func(p *declarativerelease.Observation, _ *rehomePlacement, _ *[]declarativerelease.ResourceIdentity) {
			p.Resources[2].ResourceVersion = "104"
		}},
		{"different generation", func(p *declarativerelease.Observation, _ *rehomePlacement, _ *[]declarativerelease.ResourceIdentity) {
			p.Resources[2].Generation++
		}},
		{"different UID", func(p *declarativerelease.Observation, _ *rehomePlacement, _ *[]declarativerelease.ResourceIdentity) {
			p.Resources[2].UID = "recreated"
		}},
		{"omitted permission declaration", func(_ *declarativerelease.Observation, _ *rehomePlacement, ids *[]declarativerelease.ResourceIdentity) {
			*ids = (*ids)[1:]
		}},
		{"ambiguous same-name Role", func(_ *declarativerelease.Observation, l *rehomePlacement, _ *[]declarativerelease.ResourceIdentity) {
			l.RBAC[1] = l.RBAC[0]
		}},
		{"unreviewed permission shape", func(_ *declarativerelease.Observation, l *rehomePlacement, _ *[]declarativerelease.ResourceIdentity) {
			l.RBAC[1].Declaration.ShapeDigest = ""
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, l, ids := pre, placement, slices.Clone(companions)
			p.Resources, l.RBAC = slices.Clone(pre.Resources), slices.Clone(placement.RBAC)
			tc.mutate(&p, &l, &ids)
			if err := checkRegistryRehomeSuccessorPrewrite(p, baseline, l, ids); err == nil {
				t.Fatal("changed permissions inventory was accepted")
			}
		})
	}
}
