package platformconfig

import (
	"fugue/internal/model"
	"fugue/internal/testkit"
	"maps"
	"reflect"
	"slices"
	"testing"
)

func TestCompileHostedDeclarationRestoreBindsSeparateHistoryAndExcludesRoutes(t *testing.T) {
	historical, _ := externalFourRouteEditWithThirdEndpoint(t, true)
	source, edit := externalFourRouteEdit(t)
	host := edit.Intent.Routes[0].Hostname
	plan := HostedDeclarationRestorePlan{History: historicalRestoreReference(historical.Publication), Target: edit.Intent.DNS[0].Hostname, Family: "A", Held: HostedAddressHold{"edge-c", "edge-group-b", "93.184.216.36"}}
	source.Publication.FencingToken++
	source.Publication.ReleaseID, source.Publication.ReleaseSetID = "selected-full", "selected-parent"
	source.PriorHolds, source.EffectiveHolds = []HostedAddressHold{plan.Held}, []HostedAddressHold{plan.Held}
	baseline, err := stageBaselineExternalPaths(source.PriorIntent, edit, []string{host})
	mustNoErr(t, err)
	c, err := CompileHostedDeclarationRestore(baseline, source, plan, historical.Prior)
	mustNoErr(t, err)
	for _, a := range []model.PlatformArtifact{c.DNSArtifact, c.ReleaseArtifact} {
		got, err := HostedDeclarationRestoreAuthority(a)
		testkit.Requiref(t, !(err != nil || got == nil || *got != plan), "missing pinned restore plan on %s: %+v %v", a.ArtifactKind, got, err)
		a.Metadata = maps.Clone(a.Metadata)
		a.Metadata[HostedDeclarationRestoreMetadata] += " "
		testkit.WantErr(t, testkit.Err(HostedDeclarationRestoreAuthority(a)), "noncanonical signed restore claim")
	}
	testkit.Require(t, !(len(c.InputSnapshot.HostedAddressReservations) != 1 || c.InputSnapshot.HostedAddressReservations[0].Source != source.Publication), "restored custody mistakenly depends on historical serving authority")
	// The fresh capture can change ranking even if the declared DNS, eligible
	// endpoints, configured policy and verified routing have not changed.
	// The ordinary compile would update the query output, which is outside
	// this recovery's authority.
	newCapture := baseline
	newCapture.RuntimeSnapshot.DNSSelections = slices.Clone(baseline.RuntimeSnapshot.DNSSelections)
	newCapture.RuntimeSnapshot.DNSSelections[0].Reason = "new ranking"
	newCapture.RuntimeSnapshot.DNSSelections[0].RankingVersion = "rank-v2"
	unbound, err := Compile(newCapture)
	testkit.Require(t, !(err != nil || reflect.DeepEqual(unbound.DNSArtifact.Content["query_views"], c.DNSArtifact.Content["query_views"])), "test did not reproduce query selector drift", err)
	retained, err := CompileHostedDeclarationRestore(newCapture, source, plan, historical.Prior)
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(retained.DNSArtifact.Content, c.DNSArtifact.Content) || !reflect.DeepEqual(retained.InputSnapshot.DNSSelections, c.InputSnapshot.DNSSelections) || retained.InputSnapshot.DNSSelections[0].ObservedAt != source.PriorDNSSelections[0].ObservedAt), "restoration changed the bound configuration or redated selector evidence", err)
	edit.Policy.DNSAnswerRules = slices.Clone(edit.Policy.DNSAnswerRules)
	edit.Policy.DNSAnswerRules[0].TTLSeconds++
	isolated, err := CompileHostedDeclarationRestore(edit, source, plan, historical.Prior)
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(isolated.DNSArtifact.Content, c.DNSArtifact.Content) || !reflect.DeepEqual(isolated.RouteArtifact.Content, c.RouteArtifact.Content) || !reflect.DeepEqual(isolated.TLSArtifact.Content, c.TLSArtifact.Content)), "restore incorporated independently pending route, policy or TLS changes", err)
	changed := source
	changed.PriorRuntime.DNSSelections = slices.Clone(source.PriorRuntime.DNSSelections)
	changed.PriorRuntime.DNSSelections[0].Reason = "not the signed selector input"
	testkit.WantErr(t, testkit.Err(CompileHostedDeclarationRestore(edit, changed, plan, historical.Prior)), "restore accepted a different selected compiler input")
	changed = source
	changed.EffectiveHolds = append(slices.Clone(source.EffectiveHolds), HostedAddressHold{"edge-extra", "edge-group-extra", "93.184.216.39"})
	testkit.WantErr(t, testkit.Err(CompileHostedDeclarationRestore(edit, changed, plan, historical.Prior)), "restore accepted unrelated changes in current effective holds")
}

func historicalRestoreReference(ref PreviousTrafficPublicationReference) PreviousTrafficPublicationReference {
	ref.ReleaseSetID, ref.ReleaseID = "historical-parent", "historical-full"
	return ref
}

func TestRestoreExternalHeldDeclarationChangesOnlyOneRR(t *testing.T) {
	old, edit := externalFourRouteEditWithThirdEndpoint(t, true)
	current, _ := externalFourRouteEdit(t)
	held := HostedAddressHold{"edge-c", "edge-group-b", "93.184.216.36"}
	name := edit.Intent.DNS[0].Hostname
	holds := []HostedAddressHold{held}
	got, err := RestoreExternalHeldDeclaration(current.Prior, old.Prior, name, "A", held, holds, holds)
	mustNoErr(t, err)
	unchanged := got
	unchanged.Records = slices.Clone(got.Records)
	changed := 0
	for i, r := range unchanged.Records {
		if r.Hostname == name && r.Type == "A" && len(r.Values) == 3 && slices.Contains(r.Values, held.Address) {
			changed++
			unchanged.Records[i].Values = slices.DeleteFunc(slices.Clone(r.Values), func(ip string) bool { return ip == held.Address })
		}
	}
	testkit.Require(t, !(changed != 1 || !reflect.DeepEqual(unchanged, current.Prior)), "restoration changed query views, probes, path bindings or another DNS declaration")
	current.Prior, current.PriorHolds, current.EffectiveHolds = got, holds, holds
	_, pendingEdit := externalFourRouteEdit(t)
	stage, capture, err := CompileHostedPathWithCapture(pendingEdit, current)
	mustNoErr(t, err)
	offers, err := BuildHostedScopeProposals(current, stage, capture)
	testkit.Requiref(t, !(err != nil || len(offers) != 1 || len(offers[0].Physical) != 3 || len(offers[0].Eligible) != 2), "restored declaration did not survive independent compilation: %v", err)
}

func TestRestoreExternalHeldDeclarationRejectsUnboundChanges(t *testing.T) {
	old, edit := externalFourRouteEditWithThirdEndpoint(t, true)
	current, _ := externalFourRouteEdit(t)
	held := HostedAddressHold{"edge-c", "edge-group-b", "93.184.216.36"}
	name := edit.Intent.DNS[0].Hostname
	for _, tc := range []struct {
		name string
		edit func(*DNSArtifactPayload, *DNSArtifactPayload, *[]HostedAddressHold, *[]HostedAddressHold)
	}{
		{"not currently held", func(_, _ *DNSArtifactPayload, _, live *[]HostedAddressHold) { *live = nil }},
		{"not previously held", func(_, _ *DNSArtifactPayload, prior, _ *[]HostedAddressHold) { *prior = nil }},
		{"different owner", func(_, historical *DNSArtifactPayload, _, _ *[]HostedAddressHold) {
			for i := range historical.Records {
				if r := &historical.Records[i]; r.Hostname == name && r.Type == "A" {
					r.TenantID = "different-tenant"
				}
			}
		}},
		{"changed TTL", func(_, historical *DNSArtifactPayload, _, _ *[]HostedAddressHold) {
			for i := range historical.Records {
				if r := &historical.Records[i]; r.Hostname == name && r.Type == "A" {
					r.TTL++
				}
			}
		}},
		{"history did not register the held address", func(_, historical *DNSArtifactPayload, _, _ *[]HostedAddressHold) {
			for i := range historical.Records {
				if r := &historical.Records[i]; r.Hostname == name && r.Type == "A" {
					r.Values = slices.Clone(r.Values)
					r.Values[slices.Index(r.Values, held.Address)] = "93.184.216.37"
				}
			}
		}},
		{"fallback can return the held address", func(base, _ *DNSArtifactPayload, _, _ *[]HostedAddressHold) {
			base.QueryViews = slices.Clone(base.QueryViews)
			for i := range base.QueryViews {
				v := &base.QueryViews[i]
				v.Records = slices.Clone(v.Records)
				for j := range v.Records {
					if r := &v.Records[j]; r.Name == name && r.Type == "A" {
						r.Values = append(slices.Clone(r.Values), held.Address)
					}
				}
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base, historical := current.Prior, old.Prior
			historical.Records = slices.Clone(historical.Records)
			prior, live := []HostedAddressHold{held}, []HostedAddressHold{held}
			tc.edit(&base, &historical, &prior, &live)
			testkit.WantErr(t, testkit.Err(RestoreExternalHeldDeclaration(base, historical, name, "A", held, prior, live)), "unbound declaration restore was accepted")
		})
	}
}

func TestRestoredExternalDeclarationSurvivesRefreshAndIndependentPathEdit(t *testing.T) {
	history, _ := externalFourRouteEditWithThirdEndpoint(t, true)
	source, pending := externalFourRouteEdit(t)
	host := pending.Intent.Routes[0].Hostname
	target := pending.Intent.DNS[0].Hostname
	held := HostedAddressHold{"edge-c", "edge-group-b", "93.184.216.36"}
	source.PriorHolds, source.EffectiveHolds = []HostedAddressHold{held}, []HostedAddressHold{held}
	restored, err := RestoreExternalHeldDeclaration(source.Prior, history.Prior, target, "A", held, source.PriorHolds, source.EffectiveHolds)
	mustNoErr(t, err)
	custody, err := BindRestoredExternalDeclaration(source, history.Prior, target, "A", held)
	testkit.Requiref(t, !(err != nil || custody.Shared == nil || len(custody.Physical.Targets) != 3), "missing shared declaration history: %+v %v", custody, err)
	source.Prior = restored
	source.Inherited = []HostedAddressReservation{custody}
	source.Publication.ReleaseID = "restored-full"
	source.Publication.ReleaseSetID = "restored-parent"
	source.Publication.FencingToken++
	baselineReq, err := stageBaselineExternalPaths(source.PriorIntent, pending, []string{host})
	mustNoErr(t, err)
	refresh, err := CompileIndependentManagedBaseline(source, baselineReq)
	mustNoErr(t, err)
	got := refresh.InputSnapshot.HostedAddressReservations
	testkit.Requiref(t, !(len(got) != 1 || got[0].Source != source.Publication || !reflect.DeepEqual(got[0].Record, custody.Record) || !reflect.DeepEqual(got[0].Physical, custody.Physical) || !reflect.DeepEqual(got[0].Shared, custody.Shared)), "plain refresh lost shared custody: %+v", got)
	compiled, capture, err := CompileHostedPathWithCapture(pending, source)
	mustNoErr(t, err)
	p, err := BuildHostedScopeProposals(source, compiled, capture)
	testkit.Requiref(t, !(err != nil || len(p) != 1 || len(p[0].Physical) != 3 || len(p[0].Eligible) != 2), "independent path publication could not consume the retained RR: %v", err)
	priorDNS, nextDNS := refresh.DNSArtifact, compiled.DNSArtifact
	priorDNS.ScopeKey, nextDNS.ScopeKey = GlobalScopeKey, GlobalScopeKey
	testkit.NoErr(t, ValidateScopedHostedPublicationTransition(priorDNS, nextDNS), "serving admission rejected unaffected declaration")
	fresh := testkit.Must(DecodeDNSArtifact(nextDNS))(t)
	for _, v := range fresh.QueryViews {
		for _, r := range v.Records {
			testkit.Require(t, !(r.Name == custody.Record.Hostname && slices.Contains(r.Values, held.Address)), "refresh made the held address eligible")
		}
	}
	t.Run("ordinary replica refresh leaves shared custody unchanged", func(t *testing.T) {
		// The shared target has a pending scoped change. Only the
		// independent app is allowed to change between these publications.
		ordinary := pending
		root := ordinary.Intent.Routes[0]
		root.AppID, root.Hostname = "independent", "independent.example.test"
		root.RecordOriginForTest(t, "/", "runtime-independent")
		ordinary.Intent.Routes = append(slices.Clone(ordinary.Intent.Routes), root)
		ordinary.RuntimeSnapshot.Origins = append(slices.Clone(ordinary.RuntimeSnapshot.Origins), OriginObservation{Ref: root.OriginRef, RuntimeID: root.RuntimeID, ObservedAt: *ordinary.RuntimeSnapshot.CapturedAt, Status: "active"})
		for _, enabled := range []bool{false, true} {
			ordinary.Intent.Routes[len(ordinary.Intent.Routes)-1].Enabled = enabled
			_, scope, err := CompileHostedPathWithCapture(ordinary, source)
			mustNoErr(t, err)
			if scope == nil || len(scope.ExternalHosts) != 1 || len(scope.Hosts) != 0 {
				t.Fatal("shared edit lost its independent admission")
			}
			input, err := IndependentManagedBaselineRequest(source, ordinary, scope)
			mustNoErr(t, err)
			candidate, err := CompileIndependentManagedBaseline(source, input)
			mustNoErr(t, err)
			dns := candidate.DNSArtifact
			dns.ScopeKey = GlobalScopeKey
			mustNoErr(t, ValidateHostedFleetHandoffTransition(priorDNS, dns))
			if !reflect.DeepEqual(got, candidate.InputSnapshot.HostedAddressReservations) {
				t.Fatal("ordinary refresh changed a reserved record")
			}
			found := false
			for _, r := range input.Intent.Routes {
				if r.AppID == root.AppID {
					found = true
					if r.Enabled != enabled {
						t.Fatal("isolated input reverted the replica change")
					}
				}
			}
			if !found {
				t.Fatal("independent app disappeared")
			}
		}
	})
	source.EffectiveHolds = nil
	testkit.WantErr(t, testkit.Err(CompileIndependentManagedBaseline(source, baselineReq)), "a missing hold silently changed the retained declaration")
}
