package api

import (
	"context"
	"net"
	"net/netip"
	"slices"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/store"
	"github.com/miekg/dns"
)

// Nil means incomplete authority evidence. Empty TXT answers from all
// authorities are different from unreachable, non-authoritative or failed DNS.
type siteDNSAnswers [][]string

func (answers siteDNSAnswers) status(v store.SiteVerification) string {
	if v.WithdrawnAt != nil {
		if answers.absent(v.Value) && v.AbsentSince != nil {
			return "withdrawn"
		}
		return "withdrawing"
	}
	if len(answers) == 0 {
		return "unknown"
	}
	for _, values := range answers {
		if !slices.Contains(values, v.Value) {
			return "pending"
		}
	}
	return "published"
}

func (answers siteDNSAnswers) absent(value string) bool {
	if len(answers) == 0 {
		return false
	}
	for _, values := range answers {
		if slices.Contains(values, value) {
			return false
		}
	}
	return true
}

func (s *Server) siteAnswers(ctx context.Context, host string) siteDNSAnswers {
	hint, err := s.verifiedDNSDelegationHints(s.appBaseDomain)
	if err != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var all siteDNSAnswers
	for _, ns := range hint.Nameservers {
		addresses := uniqueSortedStrings(hint.ARecords[ns])
		if len(addresses) == 0 {
			return nil
		}
		for _, address := range addresses {
			if ip, err := netip.ParseAddr(address); err != nil || !platformconfig.PublicDNSFlattenIP(ip) {
				return nil
			}
			values, ok := querySiteTXT(ctx, net.JoinHostPort(address, "53"), host)
			if !ok {
				return nil
			}
			all = append(all, values)
		}
	}
	return all
}

func querySiteTXT(ctx context.Context, address, host string) ([]string, bool) {
	msg := new(dns.Msg)
	msg.SetQuestion(dns.Fqdn(host), dns.TypeTXT)
	msg.RecursionDesired = false
	client := dns.Client{Net: "tcp", Timeout: 1500 * time.Millisecond}
	resp, _, err := client.ExchangeContext(ctx, msg, address)
	if err != nil || resp == nil || !resp.Authoritative || resp.Truncated || !resp.Response || len(resp.Question) != 1 || resp.Question[0] != msg.Question[0] {
		return nil, false
	}
	if resp.Rcode != dns.RcodeSuccess && resp.Rcode != dns.RcodeNameError {
		return nil, false
	}
	var values []string
	for _, rr := range resp.Answer {
		txt, ok := rr.(*dns.TXT)
		if !ok || !strings.EqualFold(txt.Hdr.Name, msg.Question[0].Name) || txt.Hdr.Class != dns.ClassINET || resp.Rcode != dns.RcodeSuccess {
			return nil, false
		}
		values = append(values, strings.Join(txt.Txt, ""))
	}
	return values, true
}

// One claim per global capture. No probe runs when there are no withdrawals.
// A name can be released only if the verified DNS child and every published
// nameserver agree, including after the cache hold.
func (s *Server) reconcileSiteWithdrawal(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	v, err := s.store.NextSiteWithdrawal(ctx)
	if err == store.ErrNotFound {
		return
	}
	if err == nil {
		absent := s.siteAnswers(ctx, v.Hostname).absent(v.Value)
		if absent {
			absent = s.siteRemovedFromVerifiedDNS(v)
		}
		err = s.store.ObserveSiteWithdrawal(ctx, v, absent)
	}
	if err != nil && s.log != nil {
		s.log.Printf("site verification withdrawal pending: %v", err)
	}
}

func (s *Server) siteRemovedFromVerifiedDNS(v store.SiteVerification) bool {
	parent, ok, err := s.verifiedPlatformArtifactForScope(model.PlatformArtifactKindReleaseSet, "global")
	if err != nil || !ok {
		return false
	}
	child, err := s.consumerAssignmentChild(parent, model.PlatformArtifactKindDNSAnswerBundle)
	if err != nil || s.store.VerifyPlatformArtifactIntegrity(child) != nil {
		return false
	}
	payload, err := platformconfig.DecodeDNSArtifact(child)
	if err != nil {
		return false
	}
	for _, record := range payload.Records {
		if record.Hostname == v.Hostname && record.Type == "TXT" && slices.Contains(record.Values, v.Value) {
			return false
		}
	}
	current, release, found, err := s.store.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "full")
	return err == nil && found && current.ID == parent.ID && current.ContentHash == parent.ContentHash && release.VerificationState == model.PlatformArtifactVerificationStateVerified
}
