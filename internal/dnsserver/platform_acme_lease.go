package dnsserver

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"io"
	"maps"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconsumer"
	"github.com/miekg/dns"
)

const platformACMELeasePurpose = "fugue/platform-acme-txt/v1\x00"
const platformACMEMaxLease = 30 * time.Minute

var platformACMEValue = regexp.MustCompile(`^[A-Za-z0-9_-]{43}$`)
var platformACMEDigest = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)
var platformACMELabel = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)

// An independent signing key can only add short-lived TXT values at the apex
// challenge name of the explicitly configured platform zone. It cannot create
// or acknowledge a DNS release, or sign another kind of artifact.
type platformACMELease struct {
	Zone       string   `json:"zone"`
	ReleaseID  string   `json:"release_id"`
	ParentHash string   `json:"parent_hash"`
	Fence      int64    `json:"fence"`
	Issued     int64    `json:"issued_unix"`
	Expires    int64    `json:"expires_unix"`
	Values     []string `json:"values"`
}

func platformACMEZoneValid(zone string) bool {
	if len(zone) > 237 || !strings.Contains(zone, ".") {
		return false
	}
	for _, label := range strings.Split(zone, ".") {
		if !platformACMELabel.MatchString(label) {
			return false
		}
	}
	return true
}

func decodePlatformACMELease(raw []byte, key ed25519.PublicKey, zone string, now time.Time) *platformACMELease {
	var wire struct {
		Payload   []byte `json:"payload"`
		Signature []byte `json:"signature"`
	}
	strict := func(raw []byte, to any) bool {
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		return dec.Decode(to) == nil && dec.Decode(new(any)) == io.EOF
	}
	if len(key) != ed25519.PublicKeySize || !strict(raw, &wire) || len(wire.Signature) != ed25519.SignatureSize ||
		!ed25519.Verify(key, append([]byte(platformACMELeasePurpose), wire.Payload...), wire.Signature) {
		return nil
	}
	var lease platformACMELease
	if !strict(wire.Payload, &lease) || !platformACMEZoneValid(zone) || lease.Zone != zone ||
		lease.ReleaseID == "" || len(lease.ReleaseID) > 128 || !platformACMEDigest.MatchString(lease.ParentHash) ||
		lease.Fence < 1 || len(lease.Values) < 1 || len(lease.Values) > 4 ||
		lease.Issued < now.Add(-platformACMEMaxLease).Unix() || lease.Issued > now.Unix() ||
		lease.Expires <= now.Unix() || lease.Expires > lease.Issued+int64(platformACMEMaxLease/time.Second) {
		return nil
	}
	seen := map[string]bool{}
	for _, value := range lease.Values {
		if !platformACMEValue.MatchString(value) || seen[value] {
			return nil
		}
		seen[value] = true
	}
	return &lease
}

func (s *Service) platformACMEConfigValid() bool {
	path, value := s.Config.PlatformACMELeaseFile, s.Config.PlatformACMEPublicKey
	if path == "" && value == "" {
		return true
	}
	key, err := base64.StdEncoding.Strict().DecodeString(value)
	return filepath.IsAbs(path) && err == nil && len(key) == ed25519.PublicKeySize &&
		platformACMEZoneValid(s.Config.Zone) && s.platformServingRequired()
}

func (s *Service) runPlatformACMELease(ctx context.Context) {
	key, _ := base64.StdEncoding.Strict().DecodeString(s.Config.PlatformACMEPublicKey)
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		raw, _ := platformconsumer.ReadFile(s.Config.PlatformACMELeaseFile, 4096)
		s.platformACMELease.Store(decodePlatformACMELease(raw, key, s.Config.Zone, time.Now().UTC()))
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
	}
}

// Attach to a copy for this TXT question alone. The normal wire handling and
// decision replay then use the same bounded RRset and effective expirations.
// A failed fetch, a new checkpoint, a hosted decision, or a signed exact
// non-challenge record all leave the existing response path authoritative.
func (s *Service) withPlatformACMELease(st *dnsServingState, req *dns.Msg, now time.Time) *dnsServingState {
	lease := s.platformACMELease.Load()
	if lease == nil || st.hostedBlocked || st.hostedWire != nil || req.Opcode != dns.OpcodeQuery || len(req.Question) != 1 ||
		!st.record.Positive || st.record.Signature == "" || lease.Issued > now.Unix() || lease.Expires <= now.Unix() {
		return st
	}
	q := req.Question[0]
	name := "_acme-challenge." + lease.Zone
	if q.Qclass != dns.ClassINET || q.Qtype != dns.TypeTXT || !strings.EqualFold(q.Name, dns.Fqdn(name)) {
		return st
	}
	r := st.record.Candidate.Release
	persisted := s.platformCheckpoint.Load()
	if persisted == nil || persisted.record.Signature != st.record.Signature || r.ID != lease.ReleaseID ||
		r.FencingToken != lease.Fence || st.record.Parent.ContentHash != lease.ParentHash ||
		st.payload.Policy.MaxStaleSeconds <= 0 {
		return st
	}
	for _, zone := range st.zoneOrder {
		if nameWithinZone(name, zone) {
			if zone != lease.Zone {
				return st
			}
			break
		}
	}
	z, ok := st.zones[lease.Zone]
	until := time.Unix(lease.Expires, 0)
	if bound := st.payload.checkpointValidUntil(st.record.AppliedAt); bound.Before(until) {
		until = bound
	}
	if !ok || until.Sub(now) < time.Second || st.payload.checkpointExpired(st.record.AppliedAt, now) {
		return st
	}
	rec := model.EdgeDNSRecord{Name: name, Type: "TXT", TTL: 30, RecordKind: model.EdgeDNSRecordKindACMEChallenge}
	if entries, exists := z.records[name]; exists {
		if len(entries) != 1 || entries[0].record.Type != "TXT" || entries[0].record.RecordKind != model.EdgeDNSRecordKindACMEChallenge ||
			len(entries[0].record.Values) > 16 {
			return st
		}
		var err error
		rec, err = filterDNSRecordValues(entries[0].record, now)
		if err != nil {
			return st
		}
		rec.Values = slices.Clone(rec.Values)
		for _, value := range rec.Values {
			if !platformACMEValue.MatchString(value) {
				return st
			}
		}
	}
	for _, entry := range z.records[edgeDNSWildcardName(name)] {
		if entry.record.Type == "CNAME" || entry.record.Type == "TXT" {
			return st
		}
	}
	rec.TTL = min(rec.TTL, 30)
	rec.ValueExpirations = maps.Clone(rec.ValueExpirations)
	if rec.ValueExpirations == nil {
		rec.ValueExpirations = make(map[string]time.Time, len(lease.Values))
	}
	for value := range rec.ValueExpirations {
		if !slices.Contains(rec.Values, value) {
			delete(rec.ValueExpirations, value)
		}
	}
	for _, value := range lease.Values {
		if !slices.Contains(rec.Values, value) {
			rec.Values = append(rec.Values, value)
			rec.ValueExpirations[value] = until
		}
	}
	// Keep the aggregate RRset small without truncating an existing signed
	// ACME lease (including on UDP clients without EDNS).
	if len(rec.Values) > 4 {
		return st
	}
	next := *st
	next.platformACMERow = &dnsServingRecord{record: rec}
	return &next
}
