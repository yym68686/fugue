package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/netip"
	"strings"
	"time"

	"github.com/miekg/dns"
)

// This observation deliberately avoids the runner's resolver and its cache.
// A negative AAAA response needs a zone proof. An empty successful exchange
// or a referral is not evidence that an address has been withdrawn.
type dnsWitness struct {
	Address string
	Host    string
	Network string
	Answers []string
	MaxTTL  uint32
}

func (w *dnsWitness) accept(q, reply *dns.Msg) error {
	if reply == nil || reply.Id != q.Id || !reply.Response || reply.Truncated || !reply.Authoritative ||
		reply.Rcode != dns.RcodeSuccess || len(reply.Question) != 1 || reply.Question[0] != q.Question[0] {
		return errors.New("incomplete authoritative DNS response")
	}
	question := q.Question[0]
	if question.Qtype == dns.TypeAAAA {
		if len(reply.Answer) != 0 {
			return errors.New("IPv6 needs independent coverage")
		}
		for _, item := range reply.Ns {
			if soa, ok := item.(*dns.SOA); ok && soa.Hdr.Class == dns.ClassINET && dns.IsSubDomain(soa.Hdr.Name, question.Name) {
				return nil
			}
		}
		return errors.New("missing DNS negative proof")
	}
	if question.Qtype != dns.TypeA || len(reply.Answer) == 0 {
		return errors.New("missing DNS route")
	}
	for _, item := range reply.Answer {
		a, ok := item.(*dns.A)
		if !ok || a.Hdr.Class != dns.ClassINET || !strings.EqualFold(a.Hdr.Name, question.Name) || a.Hdr.Ttl == 0 {
			return errors.New("unaccounted alias, record type or expiry")
		}
		w.Answers = append(w.Answers, a.A.String())
		w.MaxTTL = max(w.MaxTTL, a.Hdr.Ttl)
	}
	return nil
}

func authority(args []string, out io.Writer) error {
	if len(args) != 3 || (args[2] != "udp" && args[2] != "tcp") {
		return errors.New("expected authority, name and DNS transport")
	}
	ip, err := netip.ParseAddr(args[0])
	if err != nil || !ip.Is4() || !ip.IsGlobalUnicast() || ip.IsPrivate() || !validName(args[1]) {
		return errors.New("invalid public DNS target")
	}
	addr := netip.AddrPortFrom(ip, 53).String()
	client := dns.Client{Net: args[2], Timeout: 4 * time.Second}
	ctx, cancel := context.WithTimeout(context.Background(), 9*time.Second)
	defer cancel()
	w := dnsWitness{Address: args[0], Host: args[1], Network: args[2]}
	for _, kind := range []uint16{dns.TypeA, dns.TypeAAAA} {
		q := new(dns.Msg).SetQuestion(dns.Fqdn(w.Host), kind)
		q.RecursionDesired = false
		reply, _, err := client.ExchangeContext(ctx, q, addr)
		if err != nil {
			return errors.New("authority unreachable")
		}
		if err = w.accept(q, reply); err != nil {
			return err
		}
	}
	return json.NewEncoder(out).Encode(w)
}

func validName(name string) bool {
	if len(name) > 253 || !strings.Contains(name, ".") || strings.ContainsAny(name, " \t\r\n\\*") {
		return false
	}
	n, ok := dns.IsDomainName(name)
	return ok && n > 1
}
