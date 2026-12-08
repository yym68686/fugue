package controller

import (
	"context"
	"fmt"
	"strings"

	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/sourceimport"
)

type liveManagedImageReferenceScan struct {
	Refs     map[string]struct{}
	Complete bool
}

func (s *Service) liveManagedImageRefSetWithLookup(ctx context.Context, desiredApps, lookupApps []model.App) map[string]struct{} {
	return s.liveManagedImageRefScanWithLookup(ctx, desiredApps, lookupApps).Refs
}

func (s *Service) liveManagedImageRefScanWithLookup(ctx context.Context, desiredApps, lookupApps []model.App) liveManagedImageReferenceScan {
	out := liveManagedImageReferenceScan{Refs: make(map[string]struct{}), Complete: true}
	if s == nil || strings.TrimSpace(s.registryPushBase) == "" {
		return out
	}
	for _, app := range desiredApps {
		for _, ref := range s.desiredManagedImageRefsForApp(app) {
			out.Refs[ref] = struct{}{}
		}
	}

	client, err := s.kubeClient()
	if err != nil {
		if s.Logger != nil {
			s.Logger.Printf("skip Kubernetes live managed image reference scan; preserving desired app refs: %v", err)
		}
		out.Complete = false
		return out
	}

	deploymentsListed := false
	for _, resource := range []string{"deployments", "statefulsets", "daemonsets"} {
		if client.shared {
			if values, ok, infErr := sharedControllerKubeReadInformer.listWorkloadImageValues(resource); infErr == nil && ok {
				if resource == "deployments" {
					deploymentsListed = true
				}
				for _, val := range values {
					if ref := s.managedImageRefFromRuntimeValue(val); ref != "" {
						out.Refs[ref] = struct{}{}
					}
				}
				continue
			}
		}
		workloads, listErr := client.listWorkloads(ctx, resource)
		if listErr != nil {
			out.Complete = false
			if s.Logger != nil {
				s.Logger.Printf("skip cluster live managed image reference scan for %s: %v", resource, listErr)
			}
			continue
		}
		if resource == "deployments" {
			deploymentsListed = true
		}
		for _, workload := range workloads {
			for imageRef := range s.liveManagedImageRefsFromWorkload(workload) {
				out.Refs[imageRef] = struct{}{}
			}
		}
	}

	if deploymentsListed {
		return out
	}

	for _, app := range lookupApps {
		if strings.TrimSpace(app.ID) == "" || strings.TrimSpace(app.TenantID) == "" {
			continue
		}
		namespace := runtime.NamespaceForTenant(app.TenantID)
		name := runtime.RuntimeAppResourceName(app)
		deployment, found, err := client.getRawDeployment(ctx, namespace, name)
		if err != nil {
			out.Complete = false
			if s.Logger != nil {
				s.Logger.Printf("skip live managed image reference scan for deployment %s/%s: %v", namespace, name, err)
			}
			continue
		}
		if !found {
			continue
		}
		for imageRef := range s.liveManagedImageRefsFromDeployment(deployment) {
			out.Refs[imageRef] = struct{}{}
		}
	}
	return out
}

func (s *Service) desiredManagedImageRefsForApp(app model.App) []string {
	if s == nil || app.Spec.Replicas <= 0 {
		return nil
	}
	values := []string{s.managedDeployImageRef(app), app.Spec.Image}
	for _, source := range []*model.AppSource{
		app.Source,
		app.BuildSource,
		app.OriginSource,
		model.AppBuildSource(app),
	} {
		if source != nil {
			values = append(values, source.ResolvedImageRef)
		}
	}
	seen := map[string]struct{}{}
	refs := make([]string, 0, len(values))
	for _, value := range values {
		ref := strings.TrimSpace(s.managedImageRefFromRuntimeValue(value))
		if ref == "" {
			continue
		}
		if _, ok := seen[ref]; ok {
			continue
		}
		seen[ref] = struct{}{}
		refs = append(refs, ref)
	}
	return refs
}

func (s *Service) liveManagedImageRefsFromDeployment(deployment map[string]any) map[string]struct{} {
	return s.liveManagedImageRefsFromWorkload(deployment)
}

func (s *Service) liveManagedImageRefsFromWorkload(workload map[string]any) map[string]struct{} {
	refs := make(map[string]struct{})
	podSpec, ok := nestedMap(workload, "spec", "template", "spec")
	if !ok {
		return refs
	}
	for _, containerField := range []string{"initContainers", "containers"} {
		for _, container := range mapSlice(podSpec[containerField]) {
			if ref := s.managedImageRefFromRuntimeValue(fmt.Sprint(container["image"])); ref != "" {
				refs[ref] = struct{}{}
			}
			for _, env := range mapSlice(container["env"]) {
				if ref := s.managedImageRefFromRuntimeValue(fmt.Sprint(env["value"])); ref != "" {
					refs[ref] = struct{}{}
				}
			}
		}
	}
	return refs
}

func (s *Service) managedImageRefFromRuntimeValue(value string) string {
	if s == nil {
		return ""
	}
	if ref := managedRegistryRefFromRuntimeImageRef(value, s.registryPushBase, s.registryPullBase); ref != "" {
		return ref
	}
	return managedImageRefFromFugueAppsPath(value, s.registryPushBase)
}

func (s *Service) managedImageDigestInUse(ctx context.Context, candidate string, refs map[string]struct{}) (bool, error) {
	liveDigests := make(map[string]struct{})
	for ref := range refs {
		if digest := imageDigest(ref); digest != "" {
			liveDigests[digest] = struct{}{}
		}
	}
	if len(liveDigests) == 0 {
		return false, nil
	}

	candidateDigest := imageDigest(candidate)
	if candidateDigest == "" {
		resolve := s.resolveManagedImageDigestRef
		if resolve == nil {
			resolve = sourceimport.ResolveRemoteImageDigestRef
		}
		resolved, err := resolve(ctx, candidate)
		if err != nil {
			return false, fmt.Errorf("resolve candidate image digest %s: %w", candidate, err)
		}
		candidateDigest = imageDigest(resolved)
	}
	if candidateDigest == "" {
		return false, fmt.Errorf("resolve candidate image digest %s returned no digest", candidate)
	}
	_, inUse := liveDigests[candidateDigest]
	return inUse, nil
}

func imageDigest(imageRef string) string {
	imageRef = strings.ToLower(strings.TrimSpace(imageRef))
	index := strings.LastIndex(imageRef, "@sha256:")
	if index < 0 {
		return ""
	}
	digest := imageRef[index+1:]
	if len(digest) != len("sha256:")+64 {
		return ""
	}
	for _, r := range digest[len("sha256:"):] {
		if r < '0' || r > '9' && r < 'a' || r > 'f' {
			return ""
		}
	}
	return digest
}
