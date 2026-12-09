package api

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"fugue/internal/hosteddns"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
)

func TestFlattenCaptureBindsFreshQueryWithoutReusingLegacyCache(t *testing.T) {
	now := time.Now().UTC()
	result := platformIntentProjectionResponse{CapturedAt: now, Intent: platformconfig.PlatformIntent{Generation: "intent", DNS: []platformconfig.DNSIntent{{Hostname: "alias.example", TenantID: "tenant", Type: "ALIAS", Values: []string{"target.example"}, TTL: 60, Flatten: &platformconfig.DNSFlattenIntent{Mode: "always", Target: "target.example", IPv4Policy: "auto", IPv6Policy: "auto", TTLPolicy: "target", FallbackPolicy: "fail_closed"}}}}, Policy: platformconfig.PolicySnapshot{Generation: "policy", MaxStaleSeconds: 300}, RuntimeSnapshot: platformconfig.RuntimeSnapshot{CapturedAt: &now}, Issues: []platformProjectionIssue{{Code: "dns_flatten_observation_not_captured", Hostname: "alias.example"}}}
	intent := platformconfig.NormalizePlatformIntent(result.Intent)
	captureDNSFlattenFacts(context.Background(), &result, func(ctx context.Context, target string, record model.DNSRecord) hosteddns.Result {
		testkit.Require(t, !(target != "target.example" || record.FlattenTTLPolicy != "target" || record.FlattenFallbackPolicy != "fail_closed"), "resolver received wrong configuration")
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("unbounded resolver")
		}
		return hosteddns.Result{A: []string{"93.184.216.34"}, TTL: 120}
	})
	testkit.Requiref(t, !(len(result.RuntimeSnapshot.DNSFlatten) != 1 || len(result.Issues) != 0), "capture failed: %+v", result)
	fact := result.RuntimeSnapshot.DNSFlatten[0]
	digest, _ := platformconfig.DNSFlattenInputDigest(result.Intent.DNS[0])
	testkit.Require(t, !(fact.InputDigest != digest || fact.TargetTTL != 120 || fact.ObservedAt.Before(now) || !fact.ObservedAt.Equal(fact.CheckedAt)), "missing query provenance")
	testkit.Require(t, reflect.DeepEqual(intent, platformconfig.NormalizePlatformIntent(result.Intent)), "query changed intent")
	result.RuntimeSnapshot.DNSFlatten = nil
	captureDNSFlattenFacts(context.Background(), &result, func(context.Context, string, model.DNSRecord) hosteddns.Result {
		return hosteddns.Result{Err: errors.New("resolution failed")}
	})
	fact = result.RuntimeSnapshot.DNSFlatten[0]
	testkit.Require(t, !(!fact.ObservedAt.IsZero() || len(fact.A) != 0 || fact.Status != "error" || len(result.Issues) == 0), "failed query fabricated positive evidence")
}
