package platformconfig

import (
	"reflect"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestValidateRouteBehaviorBindsCacheAndRequestPolicies(t *testing.T) {
	policies := []model.CachePolicy{{ID: "assets", Kind: model.CachePolicyKindStaticAssets, HostnameScope: "app.example", PathPatterns: []string{"/assets/*"}, MethodAllowlist: []string{"GET", "HEAD"}, StatusAllowlist: []int{200}, TTLSeconds: 60, PurgeMode: model.CachePolicyPurgeModeGeneration}}
	route := RouteIntent{Hostname: "app.example", UpstreamURL: "https://origin.example", Enabled: true, CachePolicyID: "assets", CacheNamespace: "app_gen1"}
	mustNoErr(t, ValidateRouteBehavior([]RouteIntent{route}, policies))
	for name, mutate := range map[string]func(*RouteIntent, *[]model.CachePolicy){
		"missing namespace": func(r *RouteIntent, _ *[]model.CachePolicy) { r.CacheNamespace = "" },
		"unknown policy":    func(r *RouteIntent, _ *[]model.CachePolicy) { r.CachePolicyID = "missing" },
		"scope mismatch":    func(r *RouteIntent, _ *[]model.CachePolicy) { r.Hostname = "other.example" },
		"whitespace id":     func(r *RouteIntent, _ *[]model.CachePolicy) { r.CachePolicyID = " assets" },
	} {
		t.Run(name, func(t *testing.T) {
			bad := route
			mutate(&bad, &policies)
			if err := ValidateRouteBehavior([]RouteIntent{bad}, policies); err == nil {
				t.Fatal("invalid cache binding accepted")
			}
		})
	}
	disabled := []model.CachePolicy{{ID: "off", Kind: model.CachePolicyKindDisabled}}
	mustNoErr(t, ValidateRouteBehavior([]RouteIntent{{Hostname: "app.example", UpstreamURL: "https://origin.example", Enabled: true, CachePolicyID: "off"}}, disabled))
	validBody := model.EdgeRequestBodyPolicy{Name: "upload", Methods: []string{"POST"}, Paths: []string{"/upload"}, MaxBytes: 1024, TimeoutSeconds: 10, MaxConcurrent: 2, RetryAfterSeconds: 5}
	withBody := route
	withBody.CachePolicyID = ""
	withBody.RequestBodyPolicies = []model.EdgeRequestBodyPolicy{validBody}
	mustNoErr(t, ValidateRouteBehavior([]RouteIntent{withBody}, nil))
	badBody := withBody
	badBody.RequestBodyPolicies = []model.EdgeRequestBodyPolicy{{Name: "upload", Methods: []string{"POST"}, Paths: []string{"/upload"}, MaxBytes: 1024, TimeoutSeconds: 10, MaxConcurrent: 2}}
	if err := ValidateRouteBehavior([]RouteIntent{badBody}, nil); err == nil {
		t.Fatal("non-canonical request policy accepted")
	}
}

func TestCachePoliciesAreSortedWithoutChangingRuleOrder(t *testing.T) {
	input := PlatformIntent{Generation: "cache-order", CachePolicies: []model.CachePolicy{
		{ID: "z", Kind: model.CachePolicyKindStaticAssets, PathPatterns: []string{"/z", "/a"}},
		{ID: "a", Kind: model.CachePolicyKindHTMLDocuments, PathPatterns: []string{"/", "/*.html"}},
	}}
	normalized := NormalizePlatformIntent(input)
	testkit.Requiref(t, !(normalized.CachePolicies[0].ID != "a" || normalized.CachePolicies[1].ID != "z" || !reflect.DeepEqual(normalized.CachePolicies[1].PathPatterns, []string{"/z", "/a"})), "cache policies were not canonically sorted: %+v", normalized.CachePolicies)
	testkit.Require(t, input.CachePolicies[0].ID == "z", "normalization mutated caller input")
}

func TestCloneCachePoliciesDeepCopiesRuleLists(t *testing.T) {
	input := []model.CachePolicy{{ID: "assets", Kind: model.CachePolicyKindStaticAssets, PathPatterns: []string{"/assets/*"}, MethodAllowlist: []string{"GET"}, StatusAllowlist: []int{200}, VaryAllowlist: []string{"Accept-Encoding"}}}
	copy := CloneCachePolicies(input)
	copy[0].PathPatterns[0], copy[0].MethodAllowlist[0], copy[0].StatusAllowlist[0], copy[0].VaryAllowlist[0] = "/changed", "HEAD", 201, "Cookie"
	testkit.Require(t, !(reflect.DeepEqual(input, copy) || input[0].PathPatterns[0] != "/assets/*" || input[0].StatusAllowlist[0] != 200), "cache policy clone aliases mutable slices")
}
