package main

import (
	"net"
	"testing"

	"github.com/miekg/dns"
)

func TestAuthorityProofRequiresLocalRouteAndNegativeIPv6(t *testing.T) {
	q := new(dns.Msg).SetQuestion("edge.example.", dns.TypeA)
	r := new(dns.Msg).SetReply(q)
	r.Authoritative = true
	a := &dns.A{Hdr: dns.RR_Header{Name: q.Question[0].Name, Rrtype: dns.TypeA, Class: dns.ClassINET, Ttl: 64}, A: net.ParseIP("192.0.2.40")}
	r.Answer = []dns.RR{a}
	w := new(dnsWitness)
	if w.accept(q, r) != nil || len(w.Answers) != 1 || w.MaxTTL != 64 || w.Answers[0] != "192.0.2.40" {
		t.Fatal("valid authoritative answer lost its TTL or address")
	}
	for name, change := range map[string]func(*dns.Msg){
		"recursive":       func(m *dns.Msg) { m.Authoritative = false },
		"truncated":       func(m *dns.Msg) { m.Truncated = true },
		"different query": func(m *dns.Msg) { m.Id++ },
		"different owner": func(m *dns.Msg) { m.Answer[0].Header().Name = "other.example." },
		"zero TTL":        func(m *dns.Msg) { m.Answer[0].Header().Ttl = 0 },
		"alias":           func(m *dns.Msg) { m.Answer = []dns.RR{&dns.CNAME{Hdr: a.Hdr, Target: "other.example."}} },
	} {
		m := r.Copy()
		change(m)
		if new(dnsWitness).accept(q, m) == nil {
			t.Error("accepted", name)
		}
	}
	q.SetQuestion("edge.example.", dns.TypeAAAA)
	n := new(dns.Msg).SetReply(q)
	n.Authoritative = true
	soa := &dns.SOA{Hdr: dns.RR_Header{Name: "example.", Class: dns.ClassINET, Rrtype: dns.TypeSOA}}
	if w.accept(q, n) == nil {
		t.Error("accepted bare negative")
	}
	n.Ns = []dns.RR{soa}
	if err := w.accept(q, n); err != nil {
		t.Fatal(err)
	}
	soa.Hdr.Name = "unrelated.example."
	if w.accept(q, n) == nil {
		t.Error("accepted unrelated SOA")
	}
	soa.Hdr.Name = "example."
	n.Answer = []dns.RR{&dns.AAAA{}}
	if w.accept(q, n) == nil {
		t.Error("missed additional public address")
	}
}
