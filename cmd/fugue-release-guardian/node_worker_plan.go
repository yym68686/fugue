package main

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"

	"fugue/internal/edgegroupfront"
	"fugue/internal/releaseguardian"
	corev1 "k8s.io/api/core/v1"
)

func nodeWorkerTransportDigest(runtime nodeWorkerRuntime) (string, error) {
	type serviceBinding struct {
		UID         string
		Spec        corev1.ServiceSpec
		Annotations map[string]string
		Labels      map[string]string
	}
	binding := func(s corev1.Service) serviceBinding {
		// Status and ResourceVersion are deliberately not the transport contract.
		return serviceBinding{string(s.UID), s.Spec, s.Annotations, s.Labels}
	}
	raw, err := json.Marshal([]serviceBinding{binding(runtime.service), binding(runtime.probe)})
	if err != nil {
		return "", err
	}
	return shaDigest(raw), nil
}

func (a *frontAuthorityActivator) buildNodeWorkerPlan(ctx context.Context, j edgegroupfront.NodeWorkerJournal, r nodeWorkerRuntime, commit, declaration string) (releaseguardian.NodeWorkerPlan, error) {
	p := releaseguardian.NodeWorkerPlan{Schema: releaseguardian.NodeWorkerPlanSchema, JournalDigest: j.Digest,
		SourceCommit: commit, DeclarationDigest: declaration, Scope: releaseguardian.NodeWorkerScopeLocal}
	digest, err := nodeWorkerTransportDigest(r)
	if err != nil {
		return p, err
	}
	p.TransportDigest = digest
	retirement, err := a.loadWorkerRetirement(ctx, j)
	if err != nil {
		return p, err
	}
	if retirement != nil {
		p.Scope = releaseguardian.NodeWorkerScopeShared
		p.Retirement = retirement.binding()
	}
	return p, nil
}

func (p *workerRetirementPlan) binding() *releaseguardian.NodeWorkerRetirement {
	if p == nil {
		return nil
	}
	return &releaseguardian.NodeWorkerRetirement{DaemonSet: p.DaemonSet, DaemonSetUID: string(p.DaemonSetUID), Generation: p.Generation}
}

func (a *frontAuthorityActivator) requireNodeWorkerPlan(ctx context.Context, store *releaseguardian.AuthorityStore, fence releaseguardian.NodeWorkerFence, r nodeWorkerRuntime) error {
	j := fence.Journal
	before, present, err := store.RequireNodeWorkerPlan(ctx, fence)
	if err != nil || !present {
		return err // old journals keep their original protocol
	}
	current, err := a.buildNodeWorkerPlan(ctx, j, r, before.SourceCommit, before.DeclarationDigest)
	current.ProbeProtocol = before.ProbeProtocol
	if err != nil || !reflect.DeepEqual(current, before) {
		return errors.Join(errors.New("node Worker transport or retirement declaration diverged from the claimed mutation plan"), err)
	}
	return nil
}
