// Package applicationdns verifies and stores an application's DNS relationship.
package applicationdns

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/contract"
	"fugue/internal/tlscertificate"
)

const appDomainReadVerifyMinInterval = 30 * time.Second

type Resolver interface {
	LookupCNAME(context.Context, string) (string, error)
	LookupIPAddr(context.Context, string) ([]net.IPAddr, error)
}

type Records interface {
	ListHostedZones(tenantID string, platformAdmin bool) ([]model.HostedZone, error)
	FindHostedZoneForHostname(tenantID, hostname string, platformAdmin bool) (model.HostedZone, error)
	GetDNSRecord(zoneID, recordID string) (model.DNSRecord, error)
	ListDNSRecords(zoneID string) ([]model.DNSRecord, error)
	PutDNSRecord(model.HostedZone, model.DNSRecord, bool) (model.DNSRecord, error)
	PutAppDomain(model.AppDomain) (model.AppDomain, error)
}

type Service struct {
	Records          Records
	Resolver         Resolver
	PrimaryTarget    func(model.App) string
	Targets          func(model.App, ...string) []string
	RecordTTL        int
	CheckCertificate func(model.AppDomain, time.Time) error
}

type Observation struct {
	Verified      bool     `json:"verified"`
	RecordKind    string   `json:"record_kind,omitempty"`
	CNAME         string   `json:"cname,omitempty"`
	MatchedTarget string   `json:"matched_target,omitempty"`
	HostIPs       []string `json:"host_ips,omitempty"`
	TargetIPs     []string `json:"target_ips,omitempty"`
	Message       string   `json:"message,omitempty"`
}

func (s Service) EnsureRelationship(actorID string, app model.App, domain model.AppDomain, overwrite bool) (model.AppDomain, error) {
	domain.DNSMode = model.NormalizeAppDomainDNSMode(domain.DNSMode)
	if domain.DNSMode == "" {
		domain.DNSMode = model.AppDomainDNSModeExternal
	}
	switch domain.DNSMode {
	case model.AppDomainDNSModeManaged:
		zone, err := s.appDomainHostedZone(app, domain)
		if err != nil {
			return domain, err
		}
		if zone.Status != model.HostedZoneStatusActive {
			return domain, contract.ErrInvalidInput
		}
		recordName := appDomainDNSRecordName(domain.Hostname, zone.ZoneName)
		record := model.DNSRecord{
			ZoneID:                zone.ID,
			TenantID:              zone.TenantID,
			Name:                  recordName,
			Type:                  model.DNSRecordTypeFUGUEAPP,
			Values:                []string{app.ID},
			TTL:                   s.RecordTTL,
			FlattenMode:           model.DNSRecordFlattenModeApp,
			FlattenIPv4Policy:     model.DNSRecordFlattenIPPolicyAuto,
			FlattenIPv6Policy:     model.DNSRecordFlattenIPPolicyAuto,
			FlattenTTLPolicy:      model.DNSRecordFlattenTTLPolicyBounded,
			FlattenFallbackPolicy: model.DNSRecordFlattenFallbackStaleIfError,
			Source:                model.DNSRecordSourceAppDomain,
			SourceRefType:         "app_domain",
			SourceRefID:           domain.Hostname,
			Status:                model.DNSRecordStatusActive,
			CreatedBy:             strings.TrimSpace(actorID),
		}
		stored, err := s.Records.PutDNSRecord(zone, record, overwrite)
		if err != nil {
			return domain, err
		}
		domain.DNSZoneID = zone.ID
		domain.DNSRecordID = stored.ID
		domain.DNSRecordSource = model.DNSRecordSourceAppDomain
	case model.AppDomainDNSModeManual:
		zone, err := s.appDomainHostedZone(app, domain)
		if err != nil {
			return domain, err
		}
		domain.DNSZoneID = zone.ID
		domain.DNSRecordSource = model.DNSRecordSourceUser
	default:
		domain.DNSZoneID = ""
		domain.DNSRecordID = ""
		domain.DNSRecordSource = ""
	}
	return domain, nil
}

func (s Service) appDomainHostedZone(app model.App, domain model.AppDomain) (model.HostedZone, error) {
	if strings.TrimSpace(domain.DNSZoneID) != "" {
		zones, err := s.Records.ListHostedZones(app.TenantID, false)
		if err != nil {
			return model.HostedZone{}, err
		}
		for _, zone := range zones {
			if strings.TrimSpace(zone.ID) == strings.TrimSpace(domain.DNSZoneID) {
				if !WithinZone(domain.Hostname, zone.ZoneName) {
					return model.HostedZone{}, contract.ErrInvalidInput
				}
				return zone, nil
			}
		}
		return model.HostedZone{}, contract.ErrNotFound
	}
	return s.Records.FindHostedZoneForHostname(app.TenantID, domain.Hostname, false)
}

func appDomainDNSRecordName(hostname, zoneName string) string {
	hostname = NormalizeHostname(hostname)
	zoneName = NormalizeHostname(zoneName)
	if hostname == "" || zoneName == "" || hostname == zoneName {
		return "@"
	}
	return strings.TrimSuffix(hostname, "."+zoneName)
}

func (s Service) Verify(ctx context.Context, app model.App, domain model.AppDomain) (model.AppDomain, bool, error) {
	updated, observation, err := s.Evaluate(ctx, app, domain)
	return updated, observation.Verified, err
}

// Return the evidence from the same evaluation that produced the state, so
// diagnosis cannot substitute historical record metadata for current DNS.
func (s Service) Evaluate(ctx context.Context, app model.App, domain model.AppDomain) (model.AppDomain, Observation, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	target := s.PrimaryTarget(app)
	if target == "" {
		return domain, Observation{}, contract.ErrInvalidInput
	}

	now := time.Now().UTC()
	updated := domain
	updated.DNSMode = model.NormalizeAppDomainDNSMode(updated.DNSMode)
	if updated.DNSMode == "" {
		updated.DNSMode = model.AppDomainDNSModeExternal
	}
	wasVerified := updated.Status == model.AppDomainStatusVerified
	if domain.LastCheckedAt != nil {
		lastCheckedAt := *domain.LastCheckedAt
		updated.LastCheckedAt = &lastCheckedAt
	}
	if domain.VerifiedAt != nil {
		verifiedAt := *domain.VerifiedAt
		updated.VerifiedAt = &verifiedAt
	}
	legacyTarget := NormalizeHostname(updated.RouteTarget)
	updated.RouteTarget = target
	updated.VerificationTXTName = ""
	updated.VerificationTXTValue = ""
	updated.LastCheckedAt = &now
	updated.DNSLastCheckedAt = &now

	switch updated.DNSMode {
	case model.AppDomainDNSModeManaged:
		evaluated, verified, err := s.evaluateManagedAppDomainVerification(app, updated, wasVerified, now)
		return evaluated, Observation{Verified: verified, RecordKind: evaluated.DNSRecordKind,
			MatchedTarget: evaluated.DNSRecordID, Message: evaluated.DNSLastMessage}, err
	case model.AppDomainDNSModeManual:
		return s.evaluateManualAppDomainVerification(ctx, app, updated, wasVerified, now)
	}

	observation, err := s.InspectExternal(ctx, updated.Hostname, s.Targets(app, legacyTarget))
	if err != nil {
		return domain, Observation{}, err
	}
	verified := observation.Verified
	if verified {
		updated.Status = model.AppDomainStatusVerified
		updated.LastMessage = ""
		updated.DNSStatus = model.AppDomainDNSStatusReady
		updated.DNSRecordKind = observation.RecordKind
		updated.DNSLastMessage = ""
		if updated.VerifiedAt == nil {
			updated.VerifiedAt = &now
		}
		if !wasVerified {
			updated.TLSStatus = model.AppDomainTLSStatusPending
			updated.TLSLastMessage = ""
			updated.TLSLastCheckedAt = nil
			updated.TLSReadyAt = nil
		}
	} else {
		if updated.Status != model.AppDomainStatusVerified {
			updated.Status = model.AppDomainStatusPending
		}
		updated.DNSStatus = model.AppDomainDNSStatusPending
		updated.DNSRecordKind = model.AppDomainDNSRecordKindNone
		updated.DNSLastMessage = observation.Message
		updated.LastMessage = observation.Message
	}
	return updated, observation, nil
}

func (s Service) evaluateManagedAppDomainVerification(app model.App, domain model.AppDomain, wasVerified bool, now time.Time) (model.AppDomain, bool, error) {
	zone, err := s.appDomainHostedZone(app, domain)
	if err != nil {
		domain.Status = model.AppDomainStatusPending
		domain.DNSStatus = model.AppDomainDNSStatusPending
		domain.DNSRecordKind = model.AppDomainDNSRecordKindNone
		domain.LastMessage = "hosted DNS zone is not available for this hostname"
		domain.DNSLastMessage = domain.LastMessage
		return domain, false, nil
	}
	domain.DNSZoneID = zone.ID
	if zone.Status != model.HostedZoneStatusActive {
		domain.Status = model.AppDomainStatusPending
		domain.DNSStatus = model.AppDomainDNSStatusPending
		domain.DNSRecordKind = model.AppDomainDNSRecordKindNone
		domain.LastMessage = "hosted DNS zone is not active"
		domain.DNSLastMessage = domain.LastMessage
		return domain, false, nil
	}
	record, err := s.managedAppDomainDNSRecord(zone, domain)
	if err != nil {
		domain.Status = model.AppDomainStatusPending
		domain.DNSStatus = model.AppDomainDNSStatusPending
		domain.DNSRecordKind = model.AppDomainDNSRecordKindNone
		domain.LastMessage = "managed FUGUE_APP DNS record is missing"
		domain.DNSLastMessage = domain.LastMessage
		return domain, false, nil
	}
	if record.Source != model.DNSRecordSourceAppDomain || record.SourceRefType != "app_domain" || record.SourceRefID != domain.Hostname || record.Type != model.DNSRecordTypeFUGUEAPP {
		domain.Status = model.AppDomainStatusPending
		domain.DNSStatus = model.AppDomainDNSStatusPending
		domain.DNSRecordKind = model.AppDomainDNSRecordKindNone
		domain.LastMessage = "managed DNS record ownership does not match this app domain"
		domain.DNSLastMessage = domain.LastMessage
		return domain, false, nil
	}
	if appForRecord, ok := RecordApp(record, map[string]model.App{app.ID: app}); !ok || appForRecord.ID != app.ID {
		domain.Status = model.AppDomainStatusPending
		domain.DNSStatus = model.AppDomainDNSStatusPending
		domain.DNSRecordKind = model.AppDomainDNSRecordKindNone
		domain.LastMessage = "managed DNS record does not point to this app"
		domain.DNSLastMessage = domain.LastMessage
		return domain, false, nil
	}
	domain.DNSRecordID = record.ID
	domain.DNSRecordSource = model.DNSRecordSourceAppDomain
	domain.Status = model.AppDomainStatusVerified
	domain.DNSStatus = model.AppDomainDNSStatusReady
	domain.DNSRecordKind = model.AppDomainDNSRecordKindFlattened
	domain.LastMessage = ""
	domain.DNSLastMessage = ""
	if domain.VerifiedAt == nil {
		domain.VerifiedAt = &now
	}
	if !wasVerified {
		domain.TLSStatus = model.AppDomainTLSStatusPending
		domain.TLSLastMessage = ""
		domain.TLSLastCheckedAt = nil
		domain.TLSReadyAt = nil
	}
	return domain, true, nil
}

func (s Service) managedAppDomainDNSRecord(zone model.HostedZone, domain model.AppDomain) (model.DNSRecord, error) {
	if strings.TrimSpace(domain.DNSRecordID) != "" {
		return s.Records.GetDNSRecord(zone.ID, domain.DNSRecordID)
	}
	records, err := s.Records.ListDNSRecords(zone.ID)
	if err != nil {
		return model.DNSRecord{}, err
	}
	for _, record := range records {
		if record.Source == model.DNSRecordSourceAppDomain &&
			record.SourceRefType == "app_domain" &&
			record.SourceRefID == domain.Hostname &&
			record.Type == model.DNSRecordTypeFUGUEAPP {
			return record, nil
		}
	}
	return model.DNSRecord{}, contract.ErrNotFound
}

func (s Service) InferRelationship(app model.App, domain model.AppDomain) model.AppDomain {
	mode := model.NormalizeAppDomainDNSMode(domain.DNSMode)
	if mode == model.AppDomainDNSModeManaged || mode == model.AppDomainDNSModeManual {
		return domain
	}
	zone, record, ok := s.findOwnedAppDomainDNSRecord(app, domain.Hostname)
	if !ok {
		return domain
	}
	domain.DNSMode = model.AppDomainDNSModeManaged
	domain.DNSZoneID = zone.ID
	domain.DNSRecordID = record.ID
	domain.DNSRecordSource = model.DNSRecordSourceAppDomain
	return domain
}

func (s Service) findOwnedAppDomainDNSRecord(app model.App, hostname string) (model.HostedZone, model.DNSRecord, bool) {
	hostname = NormalizeHostname(hostname)
	if hostname == "" {
		return model.HostedZone{}, model.DNSRecord{}, false
	}
	zone, err := s.Records.FindHostedZoneForHostname(app.TenantID, hostname, false)
	if err != nil {
		return model.HostedZone{}, model.DNSRecord{}, false
	}
	records, err := s.Records.ListDNSRecords(zone.ID)
	if err != nil {
		return model.HostedZone{}, model.DNSRecord{}, false
	}
	for _, record := range records {
		if record.Source != model.DNSRecordSourceAppDomain ||
			record.SourceRefType != model.DNSRecordSourceRefTypeAppDomain ||
			record.SourceRefID != hostname ||
			record.Type != model.DNSRecordTypeFUGUEAPP ||
			model.NormalizeDNSRecordStatus(record.Status) != model.DNSRecordStatusActive {
			continue
		}
		if appForRecord, ok := RecordApp(record, map[string]model.App{app.ID: app}); ok && appForRecord.ID == app.ID {
			return zone, record, true
		}
	}
	return model.HostedZone{}, model.DNSRecord{}, false
}

func (s Service) evaluateManualAppDomainVerification(ctx context.Context, app model.App, domain model.AppDomain, wasVerified bool, now time.Time) (model.AppDomain, Observation, error) {
	// A previous FUGUE_APP relationship may have been replaced by user DNS.
	// Only a currently matching record may populate DNSRecordID.
	domain.DNSRecordID = ""
	zone, err := s.appDomainHostedZone(app, domain)
	if err != nil || zone.Status != model.HostedZoneStatusActive {
		domain.Status = model.AppDomainStatusPending
		domain.DNSStatus = model.AppDomainDNSStatusPending
		domain.DNSRecordKind = model.AppDomainDNSRecordKindNone
		domain.LastMessage = "hosted DNS zone is not active"
		domain.DNSLastMessage = domain.LastMessage
		return domain, Observation{Message: domain.DNSLastMessage}, nil
	}
	domain.DNSZoneID = zone.ID
	if record, ok := s.manualFUGUEAppDNSRecord(zone, domain, app); ok {
		domain.DNSRecordID = record.ID
		domain.Status = model.AppDomainStatusVerified
		domain.DNSStatus = model.AppDomainDNSStatusReady
		domain.DNSRecordKind = model.AppDomainDNSRecordKindFlattened
		domain.LastMessage = ""
		domain.DNSLastMessage = ""
		if domain.VerifiedAt == nil {
			domain.VerifiedAt = &now
		}
		if !wasVerified {
			domain.TLSStatus = model.AppDomainTLSStatusPending
			domain.TLSLastMessage = ""
			domain.TLSLastCheckedAt = nil
			domain.TLSReadyAt = nil
		}
		return domain, Observation{Verified: true, RecordKind: domain.DNSRecordKind,
			MatchedTarget: record.ID}, nil
	}
	observation, err := s.InspectExternal(ctx, domain.Hostname, s.Targets(app, domain.RouteTarget))
	if err != nil {
		return domain, observation, err
	}
	if observation.Verified {
		domain.Status = model.AppDomainStatusVerified
		domain.DNSStatus = model.AppDomainDNSStatusReady
		domain.DNSRecordKind = observation.RecordKind
		domain.LastMessage = ""
		domain.DNSLastMessage = ""
		if domain.VerifiedAt == nil {
			domain.VerifiedAt = &now
		}
		if !wasVerified {
			domain.TLSStatus = model.AppDomainTLSStatusPending
			domain.TLSLastMessage = ""
			domain.TLSLastCheckedAt = nil
			domain.TLSReadyAt = nil
		}
		return domain, observation, nil
	}
	domain.Status = model.AppDomainStatusPending
	domain.DNSStatus = model.AppDomainDNSStatusPending
	domain.DNSRecordKind = model.AppDomainDNSRecordKindNone
	domain.LastMessage = observation.Message
	domain.DNSLastMessage = observation.Message
	return domain, observation, nil
}

func (s Service) manualFUGUEAppDNSRecord(zone model.HostedZone, domain model.AppDomain, app model.App) (model.DNSRecord, bool) {
	records, err := s.Records.ListDNSRecords(zone.ID)
	if err != nil {
		return model.DNSRecord{}, false
	}
	for _, record := range records {
		if record.FQDN != domain.Hostname || record.Type != model.DNSRecordTypeFUGUEAPP || record.Source != model.DNSRecordSourceUser {
			continue
		}
		if appForRecord, ok := RecordApp(record, map[string]model.App{app.ID: app}); ok && appForRecord.ID == app.ID {
			return record, true
		}
	}
	return model.DNSRecord{}, false
}

func (s Service) VerifyAndPersist(ctx context.Context, app model.App, domain model.AppDomain) (model.AppDomain, bool, error) {
	updated, verified, err := s.Verify(ctx, app, domain)
	if err != nil {
		return domain, false, err
	}
	// Verification can restore a previously known domain after a DNS transition.
	// Cell workers report artifact readiness rather than legacy domain TLS state,
	// so a reusable shared certificate must not wait for a legacy worker report.
	// This is configuration readiness only; live serving gates remain separate.
	if verified && updated.Status == model.AppDomainStatusVerified && updated.TLSStatus != model.AppDomainTLSStatusReady {
		now := time.Now().UTC()
		if certErr := s.CheckCertificate(updated, now); certErr == nil {
			updated.TLSStatus = model.AppDomainTLSStatusReady
			updated.TLSLastMessage = ""
			updated.TLSLastCheckedAt = &now
			updated.TLSReadyAt = &now
		} else if !errors.Is(certErr, contract.ErrNotFound) && !errors.Is(certErr, tlscertificate.ErrInvalid) {
			return domain, false, certErr
		}
	}
	updated, err = s.Records.PutAppDomain(updated)
	if err != nil {
		return domain, false, err
	}
	return updated, verified, nil
}

func ShouldRefreshOnRead(domain model.AppDomain, now time.Time) bool {
	if domain.Status == model.AppDomainStatusVerified {
		return false
	}
	var lastChecked *time.Time
	if domain.DNSLastCheckedAt != nil {
		lastChecked = domain.DNSLastCheckedAt
	} else {
		lastChecked = domain.LastCheckedAt
	}
	if lastChecked == nil {
		return true
	}
	return now.Sub(lastChecked.UTC()) >= appDomainReadVerifyMinInterval
}

func (s Service) InspectExternal(ctx context.Context, hostname string, targets []string) (Observation, error) {
	hostname = NormalizeHostname(hostname)
	targets = UniqueHostnames(targets...)
	observation := Observation{}
	if hostname == "" {
		observation.Message = "hostname is required"
		return observation, nil
	}
	if len(targets) == 0 {
		observation.Message = "custom domain CNAME target is not configured"
		return observation, nil
	}
	cname, cnameErr := s.Resolver.LookupCNAME(ctx, hostname)
	if cnameErr == nil {
		observation.CNAME = NormalizeHostname(cname)
		for _, target := range targets {
			if observation.CNAME == NormalizeHostname(target) {
				observation.Verified = true
				observation.RecordKind = model.AppDomainDNSRecordKindCNAME
				observation.MatchedTarget = target
				return observation, nil
			}
		}
	}

	hostIPs, hostErr := s.Resolver.LookupIPAddr(ctx, hostname)
	if hostErr == nil {
		observation.HostIPs = ipAddrStrings(hostIPs)
	}
	for _, target := range targets {
		targetIPs, targetErr := s.Resolver.LookupIPAddr(ctx, target)
		if targetErr != nil || len(targetIPs) == 0 {
			continue
		}
		if len(observation.TargetIPs) == 0 {
			observation.TargetIPs = ipAddrStrings(targetIPs)
		}
		if ipListsIntersect(hostIPs, targetIPs) {
			observation.TargetIPs = ipAddrStrings(targetIPs)
			observation.Verified = true
			observation.RecordKind = model.AppDomainDNSRecordKindFlattened
			observation.MatchedTarget = target
			return observation, nil
		}
	}

	if observation.CNAME != "" {
		observation.Message = fmt.Sprintf("CNAME for %s points to %s; expected %s", hostname, observation.CNAME, targets[0])
		return observation, nil
	}
	if hostErr == nil && len(hostIPs) > 0 {
		observation.Message = fmt.Sprintf("DNS for %s resolves, but not to %s", hostname, targets[0])
		return observation, nil
	}
	observation.Message = "create a CNAME record for " + hostname + " pointing to " + targets[0]
	return observation, nil
}

func ipListsIntersect(left, right []net.IPAddr) bool {
	if len(left) == 0 || len(right) == 0 {
		return false
	}
	seen := make(map[string]struct{}, len(left))
	for _, addr := range left {
		seen[addr.IP.String()] = struct{}{}
	}
	for _, addr := range right {
		if _, ok := seen[addr.IP.String()]; ok {
			return true
		}
	}
	return false
}

func ipAddrStrings(addrs []net.IPAddr) []string {
	if len(addrs) == 0 {
		return nil
	}
	out := make([]string, 0, len(addrs))
	seen := make(map[string]struct{}, len(addrs))
	for _, addr := range addrs {
		value := addr.IP.String()
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	return out
}

func UniqueHostnames(hosts ...string) []string {
	out := make([]string, 0, len(hosts))
	seen := make(map[string]struct{}, len(hosts))
	for _, host := range hosts {
		host = NormalizeHostname(host)
		if host == "" {
			continue
		}
		if _, ok := seen[host]; ok {
			continue
		}
		seen[host] = struct{}{}
		out = append(out, host)
	}
	return out
}

func NormalizeHostname(raw string) string {
	return strings.Trim(strings.TrimSpace(strings.ToLower(raw)), ".")
}

// ResolveIntentApp matches exactly one DNS target to an application within its tenant.
func ResolveIntentApp(record model.DNSRecord, apps map[string]model.App) (model.App, bool) {
	if len(record.Values) != 1 {
		return model.App{}, false
	}
	value := strings.TrimSpace(record.Values[0])
	if app, ok := apps[value]; ok {
		return app, app.TenantID == record.TenantID
	}
	var found model.App
	for _, app := range apps {
		if app.TenantID != record.TenantID || !strings.EqualFold(app.Name, value) {
			continue
		}
		if found.ID != "" {
			return model.App{}, false
		}
		found = app
	}
	return found, found.ID != ""
}

func RecordApp(record model.DNSRecord, appByID map[string]model.App) (model.App, bool) {
	if len(record.Values) == 0 {
		return model.App{}, false
	}
	value := strings.TrimSpace(record.Values[0])
	if value == "" {
		return model.App{}, false
	}
	if app, ok := appByID[value]; ok && strings.TrimSpace(app.TenantID) == strings.TrimSpace(record.TenantID) {
		return app, true
	}
	for _, app := range appByID {
		if strings.TrimSpace(app.TenantID) != strings.TrimSpace(record.TenantID) {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(app.Name), value) {
			return app, true
		}
	}
	return model.App{}, false
}

func WithinZone(target, zone string) bool {
	target = NormalizeHostname(target)
	zone = NormalizeHostname(zone)
	return target != "" && zone != "" && (target == zone || strings.HasSuffix(target, "."+zone))
}
