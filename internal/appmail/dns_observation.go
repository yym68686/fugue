package appmail

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"fugue/internal/hosteddns"
	"fugue/internal/model"

	"github.com/miekg/dns"
)

type DNSRecordObservation struct {
	Hostname string   `json:"hostname"`
	Type     string   `json:"type"`
	Expected []string `json:"expected"`
	Observed []string `json:"observed"`
	Status   string   `json:"status"`
}

func ObserveDNS(ctx context.Context, host string, rules []model.AppMailDNSRecord, lookup func(context.Context, string, string) ([]string, error)) ([]DNSRecordObservation, string) {
	records := make([]DNSRecordObservation, len(rules))
	var wg sync.WaitGroup
	for i, rule := range rules {
		wg.Add(1)
		go func(i int, rule model.AppMailDNSRecord) {
			defer wg.Done()
			name := host
			if rule.Name != "@" {
				name = rule.Name + "." + host
			}
			observed, err := lookup(ctx, name, rule.Type)
			if observed == nil {
				observed = []string{}
			}
			status := "mismatch"
			if err != nil {
				status, observed = "unknown", []string{}
			} else if DNSMatches(rule.Type, rule.Values, observed) {
				status = "match"
			}
			records[i] = DNSRecordObservation{name, rule.Type, append([]string{}, rule.Values...), observed, status}
		}(i, rule)
	}
	wg.Wait()
	status := "verified"
	if len(records) == 0 {
		status = "unconfigured"
	}
	for _, record := range records {
		if record.Status != "match" {
			status = "pending"
		}
	}
	return records, status
}

// Query only the exact RR owner through the system resolver. Do not follow
// CNAMEs or accept unrelated answers as proof of the configured record.
func LookupDNS(ctx context.Context, host, kind string) ([]string, error) {
	client := &dns.Client{Timeout: 3 * time.Second}
	message := new(dns.Msg)
	message.SetQuestion(dns.Fqdn(host), dns.StringToType[kind])
	for _, server := range hosteddns.SystemResolvers() {
		response, _, err := client.ExchangeContext(ctx, message, server)
		if err == nil && response != nil && response.Truncated {
			client := &dns.Client{Net: "tcp", Timeout: 3 * time.Second}
			response, _, err = client.ExchangeContext(ctx, message, server)
		}
		if err != nil || response == nil || response.Truncated {
			continue
		}
		if response.Rcode == dns.RcodeNameError {
			return []string{}, nil
		}
		if response.Rcode != dns.RcodeSuccess {
			continue
		}
		return dnsAnswerValues(response, host, kind)
	}
	return nil, errors.New("mail DNS observation unavailable")
}

func dnsAnswerValues(response *dns.Msg, host, kind string) ([]string, error) {
	values := []string{}
	bytes := 0
	for _, answer := range response.Answer {
		if !strings.EqualFold(answer.Header().Name, dns.Fqdn(host)) || answer.Header().Rrtype != dns.StringToType[kind] {
			continue
		}
		var value string
		switch rr := answer.(type) {
		case *dns.MX:
			value = fmt.Sprintf("%d %s", rr.Preference, strings.ToLower(rr.Mx))
		case *dns.TXT:
			value = strings.Join(rr.Txt, "")
		case *dns.CNAME:
			value = strings.ToLower(rr.Target)
		default:
			continue
		}
		bytes += len(value)
		if len(values) >= 32 || len(value) > 4096 || bytes > 65536 {
			return nil, errors.New("mail DNS response exceeds limit")
		}
		values = append(values, value)
	}
	return values, nil
}
