package api

import (
	"encoding/json"
	"testing"

	pc "fugue/internal/platformconfig"
	"fugue/internal/testkit"
)

func TestHostedBaselineRefreshPreservesPendingPathOwners(t *testing.T) {
	const host, peer = "managed.example.test", "retained.example.test"
	prior := pc.PlatformIntent{Routes: []pc.RouteIntent{
		{Hostname: host, PathPrefix: "/", AppID: "origin"},
		{Hostname: peer, PathPrefix: "/", AppID: "retained"},
		{Hostname: peer, PathPrefix: "/api", AppID: "service"},
	}}
	reservation := pc.HostedAddressReservation{Record: pc.DNSIntent{Hostname: peer, RecordKind: "hosted"}}
	source := pc.HostedAddressSource{PriorIntent: prior, Inherited: []pc.HostedAddressReservation{reservation}}
	capture := &pc.HostedTransitionCapture{Hosts: []string{host}}
	candidate := func(routes ...pc.RouteIntent) pc.CompileResult {
		t.Helper()
		c := pc.CompileResult{InputSnapshot: pc.RuntimeSnapshot{HostedAddressReservations: []pc.HostedAddressReservation{reservation}}}
		raw, err := json.Marshal(pc.PlatformIntent{Routes: routes})
		mustNoErr(t, err)
		mustNoErr(t, json.Unmarshal(raw, &c.IntentArtifact.Content))
		return c
	}
	fresh := append([]pc.RouteIntent(nil), prior.Routes...)
	fresh[0].DeploymentGeneration = "fresh-origin"
	testkit.Require(t, canRefreshHostedBaseline(candidate(fresh...), source, capture), "valid baseline with unchanged ownership and fresh runtime rejected")
	testkit.Require(t, !canRefreshHostedBaseline(candidate(append(fresh, pc.RouteIntent{Hostname: host, PathPrefix: "/v1", AppID: "new"})...), source, capture), "forward path escaped its claim")
	testkit.Require(t, !canRefreshHostedBaseline(candidate(fresh[:2]...), source, capture), "withdrawal of an inherited path escaped its claim")
	testkit.Require(t, !canRefreshHostedBaseline(candidate(fresh...), source, nil), "unstaged desired state was treated as a baseline")
}
