package dnsserver

import (
	"errors"
	"net/netip"
	"sort"
	"time"

	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"github.com/miekg/dns"
)

type dnsServingRecord struct {
	hosted *hostedDNSDecision
	record model.EdgeDNSRecord
	plan   platformconfig.DNSReadinessPlan
	facts  []dnsReadinessFact
}
type dnsServingZone struct {
	authority platformconfig.DNSAuthorityPolicy
	records   map[string][]dnsServingRecord
}
type dnsServingState struct {
	// Only set on a per-query copy chosen by the hostname registry (or replay).
	hostedWire           *hostedDNSWire
	hostedRows           []dnsServingRecord
	hostedBlocked        bool
	platformACMERow      *dnsServingRecord
	record               dnsServingCheckpoint
	payload              dnsServingPayload
	routeID              string
	facts                []dnsReadinessFact
	checkedAt            time.Time
	fallback             string
	zones                map[string]dnsServingZone
	zoneOrder            []string
	matcher              platformconfig.DNSClientMatcher
	passiveFixed         map[string]bool
	passiveServicePolicy map[string]bool
	transition           *dnsRecordTransition
}

func (st *dnsServingState) rowsForQuery(zone, name string, kind uint16) (string, []dnsServingRecord, bool) {
	if st.hostedWire != nil {
		return name, st.hostedRows, true
	}
	if r := st.platformACMERow; r != nil && kind == dns.TypeTXT && r.record.Name == name {
		return name, []dnsServingRecord{*r}, true
	}
	records := st.zones[zone].records
	if rows, ok := records[name]; ok {
		return name, rows, true
	}
	wildcard := edgeDNSWildcardName(name)
	rows, ok := records[wildcard]
	return wildcard, rows, ok
}

func buildDNSServingState(record dnsServingCheckpoint, p dnsServingPayload, routeID, node, group string, facts []dnsReadinessFact, now time.Time) (*dnsServingState, error) {
	if err := validateServingDNSSelectors(p.Queries); err != nil {
		return nil, err
	}
	st := &dnsServingState{record: record, payload: p, routeID: routeID, facts: facts, checkedAt: now, zones: map[string]dnsServingZone{}}
	if policy := p.Policy.DNSQueryPolicy; policy != nil && policy.DynamicQuality != nil {
		st.passiveFixed = make(map[string]bool)
		if policy.OrderedProjection != nil {
			for _, row := range policy.OrderedProjection.Overrides {
				if row.NodeID == node && !row.BootstrapOnly {
					st.passiveFixed[row.Hostname+"\x00"+row.Type] = true
				}
			}
		}
		st.passiveServicePolicy = make(map[string]bool)
		for _, row := range policy.PhysicalRoutes {
			st.passiveServicePolicy[row.Hostname] = true
		}
		for _, row := range p.Policy.StaticEdgeRoutes {
			st.passiveServicePolicy[row.Hostname] = true
		}
	}
	clientFound := false
	for _, policy := range p.Policy.DNSClientPolicies {
		if policy.NodeID == node {
			var err error
			st.matcher, err = platformconfig.NewDNSClientMatcher(policy.Rules)
			if err != nil {
				return nil, err
			}
			clientFound = true
		}
	}
	if !clientFound {
		return nil, errors.New("DNS serving client policy missing")
	}
	authorities := map[string]platformconfig.DNSAuthorityPolicy{}
	for _, a := range p.Policy.DNSAuthorities {
		if a.NodeID == node {
			authorities[a.Zone] = a
		}
	}
	probes := map[string]platformconfig.DNSReadinessProbe{}
	for _, p := range p.Plan.Probes {
		probes[p.ID] = p
	}
	factByID := map[string]dnsReadinessFact{}
	for _, f := range facts {
		factByID[f.ProbeID] = f
	}
	readiness := map[string]platformconfig.DNSReadinessRecord{}
	for _, r := range p.Plan.Records {
		readiness[r.Hostname] = r
	}
	for _, view := range p.Queries {
		if view.NodeID != node {
			continue
		}
		if view.EdgeGroupID != group {
			return nil, errors.New("DNS serving group mismatch")
		}
		a, ok := authorities[view.Zone]
		if !ok {
			return nil, errors.New("DNS serving zone authority missing")
		}
		z := dnsServingZone{authority: a, records: map[string][]dnsServingRecord{}}
		for _, r := range view.Records {
			entry := dnsServingRecord{record: r}
			if req, ok := readiness[r.Name]; ok && (r.Type == "A" || r.Type == "AAAA") {
				entry.plan.Records = []platformconfig.DNSReadinessRecord{req}
				seen := map[string]bool{}
				for _, target := range req.Targets {
					for _, id := range target.ProbeIDs {
						if seen[id] {
							continue
						}
						seen[id] = true
						entry.plan.Probes = append(entry.plan.Probes, probes[id])
						if f, ok := factByID[id]; ok {
							entry.facts = append(entry.facts, f)
						}
					}
				}
			}
			z.records[r.Name] = append(z.records[r.Name], entry)
		}
		st.zones[view.Zone] = z
		st.zoneOrder = append(st.zoneOrder, view.Zone)
	}
	if len(st.zones) == 0 || len(st.zones) != len(authorities) {
		return nil, errors.New("DNS serving zone ownership incomplete")
	}
	sort.Slice(st.zoneOrder, func(i, j int) bool { return len(st.zoneOrder[i]) > len(st.zoneOrder[j]) })
	return st, nil
}

func (st *dnsServingState) answer(req *dns.Msg, remote string, now time.Time) *dns.Msg {
	return st.answerObserved(req, remote, now, nil)
}

func (st *dnsServingState) answerObserved(req *dns.Msg, remote string, now time.Time, capture *dnsDecisionCapture, runtime ...*dnsPassiveRuntime) *dns.Msg {
	resp := new(dns.Msg)
	resp.SetReply(req)
	resp.Authoritative = true
	if len(req.Question) != 1 {
		resp.Rcode = dns.RcodeFormatError
		return resp
	}
	stage, hint := capture.begin(st, req, remote, now)
	var passiveScope uint8
	returnedTransition := false
	defer func() {
		if capture != nil && !returnedTransition && stage != nil {
			publication := stage.Publication
			capture.answerPublication = &publication
		}
	}()
	q := req.Question[0]
	if st.hostedBlocked {
		resp.Rcode = dns.RcodeServerFailure
		return resp
	}
	name := normalizeName(q.Name)
	zone := ""
	for _, z := range st.zoneOrder {
		if nameWithinZone(name, z) {
			zone = z
			break
		}
	}
	if zone == "" {
		resp.Rcode = dns.RcodeRefused
		return resp
	}
	until := st.payload.checkpointValidUntil(st.record.AppliedAt)
	if st.payload.Policy.MaxStaleSeconds <= 0 || st.payload.checkpointExpired(st.record.AppliedAt, now) {
		resp.Rcode = dns.RcodeServerFailure
		return resp
	}
	z := st.zones[zone]
	a := z.authority
	soa := &dns.SOA{Hdr: dns.RR_Header{Name: fqdn(zone), Rrtype: dns.TypeSOA, Class: dns.ClassINET, Ttl: uint32(a.TTLSeconds)}, Ns: fqdn(a.Nameservers[0]), Mbox: fqdn("hostmaster." + zone), Serial: uint32(st.record.Candidate.Artifact.GenerationSequence), Refresh: uint32(a.RefreshSeconds), Retry: uint32(a.RetrySeconds), Expire: uint32(a.ExpireSeconds), Minttl: uint32(a.TTLSeconds)}
	if q.Qclass != dns.ClassINET {
		resp.Rcode = dns.RcodeRefused
		return resp
	}
	if q.Qtype == dns.TypeSOA {
		if name == zone {
			resp.Answer = []dns.RR{soa}
		} else {
			resp.Ns = []dns.RR{soa}
		}
		return resp
	}
	recordName, rows, exists := st.rowsForQuery(zone, name, q.Qtype)
	passiveWithdrawal := false
	answer := func(kind string) {
		for _, entry := range rows {
			if entry.record.Type != kind {
				continue
			}
			records, err := materializeDNSQueryScope(platformconfig.DNSQueryView{Records: []model.EdgeDNSRecord{entry.record}}, &entry.plan, st.payload.Policy.DNSReadiness, entry.facts, now, true, entry.hosted)
			if err != nil || len(records) != 1 {
				capture.record(entry, nil, hint, now, edgeDNSAnswerAudit{}, "materialization_failed")
				resp.Rcode = dns.RcodeServerFailure
				resp.Answer = nil
				return
			}
			if entry.hosted != nil || !st.payload.appVersionValidUntil.IsZero() {
				remaining := int(until.Sub(now) / time.Second)
				if remaining < 1 {
					resp.Rcode = dns.RcodeServerFailure
					resp.Answer = nil
					return
				}
				records[0].TTL = min(records[0].TTL, remaining)
			}
			if len(entry.plan.Records) > 0 && len(entry.plan.Records[0].Targets) > 0 && len(entry.record.Candidates) > 0 && len(records[0].Values) == 0 {
				capture.record(entry, &records[0], hint, now, edgeDNSAnswerAudit{}, "readiness_quorum_unavailable")
				resp.Rcode = dns.RcodeServerFailure
				resp.Answer = nil
				return
			}
			selectionAt, selectionHint := capture.selection(stage, hint, now)
			hasReadiness := len(entry.plan.Records) > 0 && len(entry.plan.Records[0].Targets) > 0
			var passive *dnsPassiveASNSelection
			var excluded []edgequality.PassiveEndpoint
			if capture != nil && capture.replaying && stage != nil && capture.selectionCursor > 0 && capture.selectionCursor <= len(stage.Selections) {
				passive = stage.Selections[capture.selectionCursor-1].PassiveASN
				if passive != nil {
					excluded = passive.Excluded
				}
			} else if len(runtime) == 1 && entry.hosted == nil && hasReadiness {
				excluded = st.forwardingExclusions(runtime[0], records[0])
			}
			if len(excluded) > 0 {
				excludeForwardingFailures(&records[0], excluded)
			}
			rrs, audit, _ := rrForEdgeDNSRecordWithGeoAuditAt(records[0], name, q.Qtype, selectionHint, nil, nil, selectionAt)
			if len(runtime) == 1 && entry.hosted == nil && (capture == nil || !capture.replaying) {
				passive = st.passiveASNSelection(runtime[0], req, remote, records[0], audit, selectionAt, hasReadiness)
				if len(excluded) > 0 {
					passive.Excluded = excluded
					passive.Decision.ObservationDigest = runtime[0].view.Digest
					passive.Decision.Mode = "active"
					if len(rrs) == 0 {
						passive.Decision.Reason = "forwarding_failure_no_alternative"
					} else if passive.Chosen == nil {
						passive.Decision.Reason = "passive_forwarding_failover"
						passive.TTL = uint32(max(1, min(30, runtime[0].view.ExpiresAt.Sub(selectionAt)/time.Second)))
					}
				}
				if stage != nil && len(stage.Selections) > 0 {
					stage.Selections[len(stage.Selections)-1].PassiveASN = passive
				}
			}
			if passive != nil {
				applyPassiveASNSelection(passive, records[0], rrs, &audit, selectionAt)
				passiveScope = passive.Scope
				if passive.Decision.Mode == "active" && passive.Decision.Reason == "forwarding_failure_no_alternative" {
					audit.Answered = nil
					audit.SelectionResult = passive.Decision.Reason
					capture.record(entry, &records[0], hint, selectionAt, audit, "")
					// A successor route proof cannot clear a forwarding failure.
					passiveWithdrawal = true
					resp.Rcode = dns.RcodeServerFailure
					resp.Answer = nil
					return
				}
			}
			capture.record(entry, &records[0], hint, selectionAt, audit, "")
			// A route quorum may survive only on candidates excluded by the
			// signed selector. This is temporary serving failure, not absence
			// of the declared RRset. Preserve selection constraints and allow
			// the existing verified per-record transition below to recover.
			if len(rrs) == 0 && (kind == "A" || kind == "AAAA") &&
				(len(entry.record.Candidates) > 0 || len(entry.record.ScopedCandidates) > 0) {
				resp.Rcode = dns.RcodeServerFailure
				resp.Answer = nil
				return
			}
			resp.Answer = append(resp.Answer, rrs...)
		}
	}
	answer(dns.TypeToString[q.Qtype])
	if resp.Rcode == dns.RcodeServerFailure && passiveWithdrawal {
		return resp
	}
	if resp.Rcode == dns.RcodeSuccess && len(resp.Answer) == 0 && (q.Qtype == dns.TypeA || q.Qtype == dns.TypeAAAA) {
		answer("CNAME")
	}
	if len(resp.Answer) == 0 && q.Qtype == dns.TypeNS && name == zone {
		for _, ns := range a.Nameservers {
			resp.Answer = append(resp.Answer, &dns.NS{Hdr: dns.RR_Header{Name: fqdn(zone), Rrtype: dns.TypeNS, Class: dns.ClassINET, Ttl: uint32(a.TTLSeconds)}, Ns: fqdn(ns)})
		}
	}
	if len(resp.Answer) == 0 && resp.Rcode == dns.RcodeSuccess {
		if !exists && name != zone {
			resp.Rcode = dns.RcodeNameError
		}
		resp.Ns = []dns.RR{soa}
	}
	// A deployment may already have invalidated this record's old route proof
	// while an unrelated record holds up whole-artifact activation. Use only a
	// complete, fresh successor quorum with equivalent DNS authorization. SOA,
	// negative responses and the persisted positive checkpoint remain unchanged.
	if resp.Rcode == dns.RcodeServerFailure && st.transition != nil && (q.Qtype == dns.TypeA || q.Qtype == dns.TypeAAAA) &&
		st.transition.hosts[recordName] {
		next := st.transition.state.answerObserved(req, remote, now, capture, runtime...)
		if next.Rcode == dns.RcodeSuccess && len(next.Answer) > 0 {
			returnedTransition = true
			return next
		}
	}
	applyPlatformECSScope(resp, req, hint)
	if passiveScope != 0 && resp.Rcode == dns.RcodeSuccess && len(resp.Answer) > 0 {
		if opt := resp.IsEdns0(); opt != nil {
			for _, option := range opt.Option {
				if subnet, ok := option.(*dns.EDNS0_SUBNET); ok && subnet != nil && subnet.SourceNetmask == passiveScope {
					subnet.SourceScope = passiveScope
				}
			}
		}
	}
	return resp
}

func applyPlatformECSScope(resp, req *dns.Msg, hint dnsGeoHint) {
	opt := req.IsEdns0()
	if opt == nil {
		return
	}
	var subnet *dns.EDNS0_SUBNET
	for _, o := range opt.Option {
		if e, ok := o.(*dns.EDNS0_SUBNET); ok {
			if subnet != nil {
				return
			}
			subnet = e
		}
	}
	if subnet == nil {
		return
	}
	ip, valid := netip.AddrFromSlice(subnet.Address)
	if !valid || subnet.SourceScope != 0 {
		return
	}
	ip = ip.Unmap()
	if !((subnet.Family == 1 && ip.Is4() && subnet.SourceNetmask <= 32) || (subnet.Family == 2 && ip.Is6() && subnet.SourceNetmask <= 128)) {
		return
	}
	resp.SetEdns0(opt.UDPSize(), false)
	scope := uint8(0)
	if hint.Source == "ecs" && (hint.Country != "" || hint.Region != "" || hint.ASN != "" || hint.EdgeGroupID != "") {
		scope = subnet.SourceNetmask
	}
	copy := *subnet
	copy.SourceScope = scope
	resp.IsEdns0().Option = append(resp.IsEdns0().Option, &copy)
}
