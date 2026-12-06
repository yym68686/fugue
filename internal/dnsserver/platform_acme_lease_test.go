package dnsserver

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"github.com/miekg/dns"
)

func TestPlatformACMELeaseRejectsInvalidOrReplayedSignatures(t *testing.T) {
	key, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	original := platformACMELease{Zone: "example.test", ReleaseID: "release", ParentHash: "sha256:" + strings.Repeat("a", 64),
		Fence: 42, Issued: now.Unix(), Expires: now.Add(10 * time.Minute).Unix(), Values: []string{strings.Repeat("a", 43)}}
	sign := func(value any, purpose string, alter bool) []byte {
		t.Helper()
		payload, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		signature := ed25519.Sign(private, append([]byte(purpose), payload...))
		if alter {
			signature[0] ^= 1
		}
		raw, err := json.Marshal(map[string][]byte{"payload": payload, "signature": signature})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	if got := decodePlatformACMELease(sign(original, platformACMELeasePurpose, false), key, original.Zone, now); got == nil {
		t.Fatal("valid lease rejected")
	}
	for _, test := range []struct {
		name string
		edit func(*platformACMELease)
	}{
		{"wrong zone", func(c *platformACMELease) { c.Zone = "other.test" }},
		{"no fence", func(c *platformACMELease) { c.Fence = 0 }},
		{"wrong digest", func(c *platformACMELease) { c.ParentHash = "sha256:bad" }},
		{"expired", func(c *platformACMELease) { c.Expires = now.Unix() }},
		{"future", func(c *platformACMELease) { c.Issued++ }},
		{"excessive duration", func(c *platformACMELease) { c.Expires = now.Add(31 * time.Minute).Unix() }},
		{"non-ACME value", func(c *platformACMELease) { c.Values = []string{"plain TXT"} }},
		{"duplicates", func(c *platformACMELease) { c.Values = append(c.Values[:1:1], c.Values[0]) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			lease := original
			test.edit(&lease)
			if decodePlatformACMELease(sign(lease, platformACMELeasePurpose, false), key, original.Zone, now) != nil {
				t.Fatal("invalid signed lease admitted")
			}
		})
	}
	for _, raw := range [][]byte{
		sign(original, platformACMELeasePurpose, true),
		sign(original, "another-purpose", false),
		sign(struct {
			platformACMELease
			Kind string `json:"kind"`
		}{original, "A"}, platformACMELeasePurpose, false),
		append(sign(original, platformACMELeasePurpose, false), []byte(" {}")...),
	} {
		if decodePlatformACMELease(raw, key, original.Zone, now) != nil {
			t.Fatal("unexpected signed or trailing content admitted")
		}
	}
}

func TestPlatformACMELeaseAffectsOnlyExactTXTUnderPersistedAuthority(t *testing.T) {
	view, plan, policy, _, now := queryExecutionFixture()
	const name = "_acme-challenge.example.test."
	view.Records[1].RecordKind = model.EdgeDNSRecordKindACMEChallenge
	lease := platformACMELease{Zone: "example.test", ReleaseID: "release", ParentHash: "sha256:" + strings.Repeat("a", 64),
		Fence: 42, Issued: now.Unix(), Expires: now.Add(12 * time.Second).Unix(), Values: []string{strings.Repeat("a", 43)}}
	st, err := buildDNSServingState(dnsServingCheckpoint{
		AppliedAt: now, Positive: true, Signature: "verified fixture", Parent: model.PlatformArtifact{ContentHash: lease.ParentHash},
		Candidate: dnsPlatformCandidate{Release: model.PlatformArtifactRelease{ID: lease.ReleaseID, FencingToken: lease.Fence}},
	}, dnsServingPayload{Plan: &plan, Queries: []platformconfig.DNSQueryView{view}, Policy: platformconfig.PolicySnapshot{
		MaxStaleSeconds: 10, DNSReadiness: &policy,
		DNSClientPolicies: []platformconfig.DNSClientPolicy{{NodeID: "dns-a"}},
		DNSAuthorities: []platformconfig.DNSAuthorityPolicy{{
			NodeID: "dns-a", Zone: lease.Zone, Nameservers: []string{"ns.example.test"}, TTLSeconds: 60,
		}},
	}}, "route", "dns-a", "edge-group-a", nil, now)
	if err != nil {
		t.Fatal(err)
	}
	var s Service
	s.platformCheckpoint.Store(&dnsPersistedCheckpoint{record: st.record})
	s.platformACMELease.Store(&lease)
	query := func(host string, kind uint16) *dns.Msg { return new(dns.Msg).SetQuestion(host, kind) }
	txt := query(strings.ToUpper(name), dns.TypeTXT)
	req := query("target.example.test.", dns.TypeA)
	if st.answer(req, "", now).Rcode != dns.RcodeServerFailure {
		t.Fatal("fixture must reproduce failed business readiness")
	}
	overlay := s.withPlatformACMELease(st, txt, now)
	capture := &dnsDecisionCapture{input: dnsDecisionReplay{Version: DNSDecisionSchema}}
	reply := overlay.answerObserved(txt, "", now, capture)
	if overlay == st || !reply.Authoritative || reply.Rcode != dns.RcodeSuccess || len(reply.Answer) != 1 {
		t.Fatalf("exact TXT not answered: %s", reply)
	}
	answer := reply.Answer[0].(*dns.TXT)
	if answer.Txt[0] != lease.Values[0] || answer.Hdr.Ttl > 10 || len(st.answer(txt, "", now).Answer) != 0 {
		t.Fatal("TXT mismatch, unsigned checkpoint mutated, or TTL outlives checkpoint")
	}
	if len(capture.input.Stages) != 1 || len(capture.input.Stages[0].Entries) != 1 ||
		capture.input.Stages[0].Entries[0].Record.Values[0] != lease.Values[0] {
		t.Fatal("wire answer missing from decision replay input")
	}
	if got, err := ReplayDNSDecision(captureDecision(t, overlay, txt, "", now)); err != nil || !got.Matched {
		t.Fatalf("independent TXT decision did not replay: %+v %v", got, err)
	}
	update := query(name, dns.TypeTXT)
	update.Opcode = dns.OpcodeUpdate
	foreign := query(name, dns.TypeTXT)
	foreign.Question[0].Qclass = dns.ClassCHAOS
	for _, q := range []*dns.Msg{req, query(name, dns.TypeA), query(name, dns.TypeAAAA),
		query(name, dns.TypeANY), query(name, dns.TypeCNAME), query("other.example.test.", dns.TypeTXT), update, foreign} {
		if s.withPlatformACMELease(st, q, now) != st {
			t.Fatalf("unexpected overlay for %s", q)
		}
	}
	for _, changed := range []func(*dnsServingState){
		func(c *dnsServingState) { c.hostedBlocked = true },
		func(c *dnsServingState) { c.record.Positive = false },
		func(c *dnsServingState) { c.record.Signature = "not persisted" },
		func(c *dnsServingState) { c.record.Candidate.Release.ID = "changed" },
		func(c *dnsServingState) { c.record.Candidate.Release.FencingToken++ },
		func(c *dnsServingState) { c.record.Parent.ContentHash = "changed" },
		func(c *dnsServingState) { c.zoneOrder = append([]string{normalizeName(name)}, c.zoneOrder...) },
	} {
		c := *st
		changed(&c)
		if s.withPlatformACMELease(&c, txt, now) != &c {
			t.Fatal("lease changed an unrelated, unverified or conflicting predecessor")
		}
	}
	if s.withPlatformACMELease(st, txt, now.Add(10*time.Second)) != st {
		t.Fatal("lease outlived the positive checkpoint")
	}
	z := st.zones[lease.Zone]
	z.records[normalizeName(name)] = []dnsServingRecord{{record: model.EdgeDNSRecord{
		Name: normalizeName(name), Type: "CNAME", Values: []string{"other.example.test"}, TTL: 60,
	}}}
	if s.withPlatformACMELease(st, txt, now) != st {
		t.Fatal("lease superseded an explicit signed alias")
	}
}
