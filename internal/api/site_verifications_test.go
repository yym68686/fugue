package api

import (
	"context"
	"errors"
	"net"
	"net/http"
	"reflect"
	"slices"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"github.com/miekg/dns"
)

const testSiteValue = "google-site-verification=synthetic_0123456789"

func TestSiteVerificationTenantLifecycle(t *testing.T) {
	db, s, writer, _, app, _ := setupAppDomainTestServer(t)
	_, reader := mustCreateAPIKey(t, db, app.TenantID, "reader", []string{"app.read"})
	other := testkit.Must(db.CreateTenant("Other workspace"))(t)
	_, foreign := mustCreateAPIKey(t, db, other.ID, "foreign", []string{"app.read", "app.write"})
	path := "/v1/apps/" + app.ID + "/route/site-verifications"
	host := app.Route.Hostname
	req := map[string]string{"expected_hostname": host, "value": testSiteValue}
	check := func(method, url, key string, body any, code int) []siteRecordView {
		t.Helper()
		res := performJSONRequest(t, s, method, url, key, body)
		if res.Code != code {
			t.Fatalf("%s %s expected %d, received %d %s", method, url, code, res.Code, res.Body.String())
		}
		if code != 200 {
			return nil
		}
		var result struct {
			Hostname    string           `json:"hostname"`
			Records     []siteRecordView `json:"records"`
			Eligibility string           `json:"eligibility"`
		}
		mustDecodeJSON(t, res, &result)
		if result.Hostname != host || result.Eligibility != "eligible" || result.Records == nil {
			t.Fatalf("wrong assignment: %+v", result)
		}
		return result.Records
	}
	check(http.MethodPost, path, reader, req, 403)
	check(http.MethodPost, path, foreign, req, 403)
	check(http.MethodGet, path, foreign, nil, 403)
	check(http.MethodPost, path, writer, map[string]string{"expected_hostname": app.Route.BaseDomain, "value": testSiteValue}, 409)
	check(http.MethodPost, path, writer, map[string]string{"expected_hostname": host, "value": testSiteValue, "type": "A"}, 400)
	for _, value := range []string{"v=spf1 +all", testSiteValue + "\nextra", "google-site-verification=", "google-site-verification=invalid token with spaces"} {
		check(http.MethodPost, path, writer, map[string]string{"expected_hostname": host, "value": value}, 400)
	}
	records := check(http.MethodPost, path, writer, req, 200)
	if len(records) != 1 || records[0].Status != "unknown" || records[0].Value != testSiteValue || records[0].ID == "" {
		t.Fatalf("missing authoritative evidence must be unknown: %+v", records)
	}
	if !reflect.DeepEqual(records, check(http.MethodPost, path, writer, req, 200)) {
		t.Fatal("idempotent request changed verification")
	}
	if !reflect.DeepEqual(records, check(http.MethodGet, path, reader, nil, 200)) {
		t.Fatal("reader did not see current state")
	}
	ctx := context.Background()
	snapshot := testkit.Must(db.CaptureRouteBusinessSnapshot(ctx))(t)
	if len(snapshot.SiteVerifications) != 1 || !snapshot.SiteVerifications[0].Matches(app) {
		t.Fatal("captured record lacks exact ownership")
	}
	otherApp := testkit.Must(db.CreateApp(app.TenantID, app.ProjectID, "other", "", app.Spec))(t)
	_, err := db.UpdateAppRoute(otherApp.ID, model.AppRoute{Hostname: host, PathPrefix: "/more"})
	if !errors.Is(err, store.ErrConflict) {
		t.Fatalf("shared path accepted: %v", err)
	}
	target := path + "/" + records[0].ID
	check(http.MethodDelete, target, foreign, nil, 403)
	check(http.MethodDelete, path+"/missing", writer, nil, 404)
	removed := check(http.MethodDelete, target, writer, nil, 200)
	if len(removed) != 1 || removed[0].Status != "withdrawing" {
		t.Fatalf("withdrawal not retained: %+v", removed)
	}
	if len(testkit.Must(db.CaptureRouteBusinessSnapshot(ctx))(t).SiteVerifications) != 0 {
		t.Fatal("withdrawn record still published")
	}
	pending := testkit.Must(db.NextSiteWithdrawal(ctx))(t)
	mustNoErr(t, db.ObserveSiteWithdrawal(ctx, pending, true))
	if _, err := db.NextSiteWithdrawal(ctx); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("cache hold was not respected", err)
	}
	req["value"] = testSiteValue + "-next"
	check(http.MethodPost, path, writer, req, 200)
	renamed := testkit.Must(db.UpdateAppRoute(app.ID, model.AppRoute{Hostname: "moved.apps.example.com"}))(t)
	if len(testkit.Must(db.CaptureRouteBusinessSnapshot(ctx))(t).SiteVerifications) != 0 {
		t.Fatal("old verification survived rename")
	}
	if err := db.ChangeSiteVerification(ctx, app, testSiteValue+"obsolete", ""); !errors.Is(err, store.ErrConflict) {
		t.Fatal("stale application view accepted", err)
	}
	if _, err := db.UpdateAppRoute(otherApp.ID, *app.Route); !errors.Is(err, store.ErrConflict) {
		t.Fatal("name recycled before DNS withdrawal", err)
	}
	host = renamed.Route.Hostname
	if len(check(http.MethodGet, path, reader, nil, 200)) != 0 {
		t.Fatal("renamed app inherited proof")
	}
}

func TestSiteVerificationEligibilityAndProjection(t *testing.T) {
	cfg := applicationDomainConfig{AppBaseDomain: "apps.example.test", ReservedHostnames: []string{"system.apps.example.test"}}
	host := "one.apps.example.test"
	app := model.App{ID: "app", ProjectID: "project", TenantID: "tenant", Route: &model.AppRoute{Hostname: host}}
	for _, route := range []model.AppRoute{{Hostname: host, PathPrefix: "/part"}, {Hostname: cfg.AppBaseDomain}, {Hostname: "www." + cfg.AppBaseDomain}, {Hostname: cfg.ReservedHostnames[0]}, {Hostname: "external.example.test"}, {Hostname: "child." + host}} {
		invalid := app
		invalid.Route = &route
		if cfg.siteEligibility(invalid) == "eligible" {
			t.Fatalf("ineligible route granted verification: %+v", route)
		}
	}
	v := store.SiteVerification{Hostname: host, TenantID: app.TenantID, ProjectID: app.ProjectID, AppID: app.ID, Value: testSiteValue}
	apps := map[string]model.App{app.ID: app}
	business := store.RouteBusinessSnapshot{SiteVerifications: []store.SiteVerification{v}}
	route := platformconfig.RouteIntent{Hostname: host, AppID: app.ID, TenantID: app.TenantID, PathPrefix: "/", UpstreamURL: "http://application", Enabled: true}
	for _, scenario := range []string{"plain", "mail", "shared", "alias", "wrong owner", "delegated child"} {
		t.Run(scenario, func(t *testing.T) {
			result := platformIntentProjectionResponse{Intent: platformconfig.PlatformIntent{Routes: []platformconfig.RouteIntent{route}}}
			mustNoErr(t, projectDefaultAppDNS(&result, apps, cfg.AppBaseDomain, 60))
			address := result.Intent.DNS[0]
			switch scenario {
			case "mail":
				result.Intent.DNS = append(result.Intent.DNS, platformconfig.DNSIntent{Hostname: host, Type: "TXT", Values: []string{"v=spf1 -all"}, TTL: 600})
			case "shared":
				result.Intent.Routes = append(result.Intent.Routes, platformconfig.RouteIntent{Hostname: host, AppID: "other", PathPrefix: "/docs"})
			case "alias":
				result.Intent.DNS = append(result.Intent.DNS, platformconfig.DNSIntent{Hostname: host, Type: "CNAME"})
			case "wrong owner":
				result.Intent.DNS[0].TenantID = "other"
			case "delegated child":
				result.Intent.DNS = append(result.Intent.DNS, platformconfig.DNSIntent{Hostname: "sub." + host, Type: "NS"})
			}
			before := result.Intent.Generation
			mustNoErr(t, projectSiteVerifications(&result, business, apps, cfg))
			if scenario != "mail" && scenario != "plain" {
				if before != result.Intent.Generation {
					t.Fatal("conflict changed DNS")
				}
				return
			}
			mustNoErr(t, platformconfig.ValidatePlatformIntent(result.Intent))
			if before == result.Intent.Generation || result.RuntimeSnapshot.IntentGeneration != result.Intent.Generation {
				t.Fatal("TXT change not bound to generation")
			}
			if len(result.Intent.DNS) != 2 {
				t.Fatal("unexpected record count", result.Intent.DNS)
			}
			for _, r := range result.Intent.DNS {
				if r.Type != "TXT" {
					if !reflect.DeepEqual(address, r) {
						t.Fatal("web DNS changed")
					}
					continue
				}
				if !slices.Contains(r.Values, testSiteValue) {
					t.Fatal("proof missing")
				}
				if scenario == "mail" && (!slices.Contains(r.Values, "v=spf1 -all") || r.TTL != 600) {
					t.Fatal("mail TXT lost")
				}
			}
		})
	}
}

func TestSiteVerificationAuthoritativeEvidence(t *testing.T) {
	v := store.SiteVerification{Value: testSiteValue}
	if (siteDNSAnswers{{testSiteValue}, {}}).status(v) != "pending" {
		t.Fatal("one authority cannot establish publication")
	}
	if (siteDNSAnswers{{testSiteValue}, nil}).absent(testSiteValue) || siteDNSAnswers(nil).absent(testSiteValue) {
		t.Fatal("partial withdrawal accepted")
	}
	listener := testkit.Must(net.Listen("tcp", "127.0.0.1:0"))(t)
	server := &dns.Server{Listener: listener, Handler: dns.HandlerFunc(func(w dns.ResponseWriter, r *dns.Msg) {
		reply := new(dns.Msg)
		reply.SetReply(r)
		reply.Authoritative = true
		switch r.Question[0].Name {
		case "ok.example.test.":
			reply.Answer = []dns.RR{&dns.TXT{Hdr: dns.RR_Header{Name: r.Question[0].Name, Rrtype: dns.TypeTXT, Class: dns.ClassINET, Ttl: 300}, Txt: []string{testSiteValue[:10], testSiteValue[10:]}}}
		case "error.example.test.":
			reply.Rcode = dns.RcodeServerFailure
		case "recursive.example.test.":
			reply.Authoritative = false
		}
		_ = w.WriteMsg(reply)
	})}
	go server.ActivateAndServe()
	defer server.Shutdown()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, name := range []string{"error", "recursive", "empty", "ok"} {
		values, ok := querySiteTXT(ctx, listener.Addr().String(), name+".example.test")
		if ok != (name == "ok" || name == "empty") {
			t.Fatal("incorrect evidence for", name)
		}
		if name == "ok" && (siteDNSAnswers{values, values}).status(v) != "published" {
			t.Fatal("split TXT not reassembled")
		}
	}
}
