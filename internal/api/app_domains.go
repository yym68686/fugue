package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"fugue/internal/api/internal/applicationdns"
	"fugue/internal/api/internal/appobservation"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/store"
	"fugue/internal/tlscertificate"
)

type appDomainAvailability struct {
	Input     string `json:"input,omitempty"`
	Hostname  string `json:"hostname,omitempty"`
	Valid     bool   `json:"valid"`
	Available bool   `json:"available"`
	Current   bool   `json:"current"`
	Reason    string `json:"reason,omitempty"`
}

type edgeDomainTLSReportRequest struct {
	Hostname       string `json:"hostname"`
	TLSStatus      string `json:"tls_status"`
	TLSLastMessage string `json:"tls_last_message,omitempty"`
	CertificatePEM string `json:"certificate_pem,omitempty"`
	PrivateKeyPEM  string `json:"private_key_pem,omitempty"`
	MetadataJSON   string `json:"metadata_json,omitempty"`
	IssuerStorage  string `json:"issuer_storage,omitempty"`
}

type edgeTLSCertificateBundleRequest struct {
	CertificatePEM string `json:"certificate_pem"`
	PrivateKeyPEM  string `json:"private_key_pem"`
	MetadataJSON   string `json:"metadata_json,omitempty"`
	IssuerStorage  string `json:"issuer_storage,omitempty"`
}

type appDomainDiagnosticCheck struct {
	Name       string `json:"name"`
	Status     string `json:"status"`
	Message    string `json:"message,omitempty"`
	Repairable bool   `json:"repairable,omitempty"`
}

type appDomainTLSCertificateSummary struct {
	Present               bool       `json:"present"`
	CertificateSHA256     string     `json:"certificate_sha256,omitempty"`
	NotAfter              *time.Time `json:"not_after,omitempty"`
	IssuerStorage         string     `json:"issuer_storage,omitempty"`
	UploadedByEdgeID      string     `json:"uploaded_by_edge_id,omitempty"`
	UploadedByEdgeGroupID string     `json:"uploaded_by_edge_group_id,omitempty"`
	UpdatedAt             *time.Time `json:"updated_at,omitempty"`
}

type appDomainDiagnosis struct {
	Domain               model.AppDomain                `json:"domain"`
	DNSTargets           []string                       `json:"dns_targets"`
	DNSObservation       applicationdns.Observation     `json:"dns_observation"`
	SharedTLSCertificate appDomainTLSCertificateSummary `json:"shared_tls_certificate"`
	Checks               []appDomainDiagnosticCheck     `json:"checks"`
	RecommendedActions   []string                       `json:"recommended_actions,omitempty"`
}

type appDomainDNSRequest struct {
	Hostname    string `json:"hostname"`
	DNSMode     string `json:"dns_mode,omitempty"`
	DNSZoneID   string `json:"dns_zone_id,omitempty"`
	DNSRecordID string `json:"dns_record_id,omitempty"`
	Overwrite   bool   `json:"overwrite,omitempty"`
}

func (s *Server) handleListAppDomains(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	app, allowed := s.loadAuthorizedAppMetadata(w, r, principal)
	if !allowed {
		return
	}
	domains, err := s.store.ListAppDomains(app.ID)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	domains = s.refreshAppDomainsForRead(r.Context(), app, domains)
	s.appendAudit(principal, "app.domains.read", "app", app.ID, app.TenantID, nil)
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"domains": domains})
}

func (s *Server) handleGetAppDomainAvailability(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	app, allowed := s.loadAuthorizedAppMetadata(w, r, principal)
	if !allowed {
		return
	}
	availability, _, err := s.inspectAppDomainAvailability(app, r.URL.Query().Get("hostname"), principal.IsPlatformAdmin())
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"availability": availability})
}

func (s *Server) handlePutAppDomain(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("app.write") {
		httpx.WriteError(w, http.StatusForbidden, "missing app.write scope")
		return
	}
	app, allowed := s.loadAuthorizedAppMetadata(w, r, principal)
	if !allowed {
		return
	}

	var req appDomainDNSRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	dnsMode := model.NormalizeAppDomainDNSMode(req.DNSMode)
	if dnsMode == "" {
		dnsMode = model.AppDomainDNSModeExternal
	}

	availability, existing, err := s.inspectAppDomainAvailability(app, req.Hostname, principal.IsPlatformAdmin())
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if !availability.Valid {
		httpx.WriteError(w, http.StatusBadRequest, availability.Reason)
		return
	}
	if !availability.Available {
		httpx.WriteError(w, http.StatusConflict, availability.Reason)
		return
	}
	target := s.primaryCustomDomainTarget(app)
	if target == "" {
		httpx.WriteError(w, http.StatusBadRequest, "custom domain CNAME target is not configured")
		return
	}
	if existing != nil {
		if existing.Status == model.AppDomainStatusVerified && (strings.TrimSpace(req.DNSMode) == "" || existing.DNSMode == dnsMode) {
			availability.Current = true
			httpx.WriteJSON(w, http.StatusOK, map[string]any{
				"domain":          *existing,
				"availability":    availability,
				"already_current": true,
			})
			return
		}
		domain := *existing
		domain.DNSMode = dnsMode
		if strings.TrimSpace(req.DNSZoneID) != "" {
			domain.DNSZoneID = strings.TrimSpace(req.DNSZoneID)
		}
		if strings.TrimSpace(req.DNSRecordID) != "" {
			domain.DNSRecordID = strings.TrimSpace(req.DNSRecordID)
		}
		domain, err = s.applicationDomainDNS().EnsureRelationship(principal.ActorID, app, domain, req.Overwrite)
		if err != nil {
			s.writeStoreError(w, err)
			return
		}
		domain, verified, err := s.applicationDomainDNS().VerifyAndPersist(r.Context(), app, domain)
		if err != nil {
			httpx.WriteError(w, http.StatusBadGateway, err.Error())
			return
		}
		availability.Current = verified
		httpx.WriteJSON(w, http.StatusOK, map[string]any{
			"domain":          domain,
			"availability":    availability,
			"already_current": false,
		})
		return
	}

	now := time.Now().UTC()
	domain := model.AppDomain{
		Hostname:    availability.Hostname,
		AppID:       app.ID,
		TenantID:    app.TenantID,
		Status:      model.AppDomainStatusPending,
		DNSMode:     dnsMode,
		DNSZoneID:   strings.TrimSpace(req.DNSZoneID),
		DNSRecordID: strings.TrimSpace(req.DNSRecordID),
		RouteTarget: target,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	domain, err = s.applicationDomainDNS().EnsureRelationship(principal.ActorID, app, domain, req.Overwrite)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	domain, verified, err := s.applicationDomainDNS().Verify(r.Context(), app, domain)
	if err != nil {
		httpx.WriteError(w, http.StatusBadGateway, err.Error())
		return
	}
	domain, err = s.store.PutAppDomain(domain)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	s.appendAudit(principal, "app.domain.put", "app", app.ID, app.TenantID, map[string]string{"hostname": domain.Hostname})
	availability.Current = verified
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"domain":          domain,
		"availability":    availability,
		"already_current": false,
	})
}

func (s *Server) handleVerifyAppDomain(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("app.write") {
		httpx.WriteError(w, http.StatusForbidden, "missing app.write scope")
		return
	}
	app, allowed := s.loadAuthorizedAppMetadata(w, r, principal)
	if !allowed {
		return
	}

	var req appDomainDNSRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	host := normalizeExternalAppDomain(req.Hostname)
	if host == "" {
		httpx.WriteError(w, http.StatusBadRequest, "hostname is required")
		return
	}
	domain, err := s.store.GetAppDomain(host)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if domain.AppID != app.ID {
		s.writeStoreError(w, store.ErrNotFound)
		return
	}
	if strings.TrimSpace(req.DNSMode) != "" {
		if dnsMode := model.NormalizeAppDomainDNSMode(req.DNSMode); dnsMode != "" {
			domain.DNSMode = dnsMode
		}
	} else {
		domain = s.applicationDomainDNS().InferRelationship(app, domain)
	}
	domain, err = s.applicationDomainDNS().EnsureRelationship(principal.ActorID, app, domain, req.Overwrite)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	updated, verified, err := s.applicationDomainDNS().VerifyAndPersist(r.Context(), app, domain)
	if err != nil {
		httpx.WriteError(w, http.StatusBadGateway, err.Error())
		return
	}
	s.appendAudit(principal, "app.domain.verify", "app", app.ID, app.TenantID, map[string]string{
		"hostname": domain.Hostname,
		"verified": strconvFormatBool(verified),
	})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"domain":   updated,
		"verified": verified,
	})
}

func (s *Server) handleGetAppDomainDiagnosis(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	app, allowed := s.loadAuthorizedAppMetadata(w, r, principal)
	if !allowed {
		return
	}
	hostname := normalizeExternalAppDomain(r.URL.Query().Get("hostname"))
	if hostname == "" {
		httpx.WriteError(w, http.StatusBadRequest, "hostname is required")
		return
	}
	domain, err := s.store.GetAppDomain(hostname)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if domain.AppID != app.ID {
		s.writeStoreError(w, store.ErrNotFound)
		return
	}
	domain = s.applicationDomainDNS().InferRelationship(app, domain)
	domain = s.refreshAppDomainForRead(r.Context(), app, domain)
	diagnosis := s.buildAppDomainDiagnosis(r.Context(), app, domain)
	s.appendAudit(principal, "app.domain.diagnose", "app", app.ID, app.TenantID, map[string]string{"hostname": domain.Hostname})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"diagnosis": diagnosis})
}

func (s *Server) handleRepairAppDomain(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("app.write") {
		httpx.WriteError(w, http.StatusForbidden, "missing app.write scope")
		return
	}
	app, allowed := s.loadAuthorizedAppMetadata(w, r, principal)
	if !allowed {
		return
	}
	var req appDomainDNSRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	hostname := normalizeExternalAppDomain(req.Hostname)
	if hostname == "" {
		httpx.WriteError(w, http.StatusBadRequest, "hostname is required")
		return
	}
	domain, err := s.store.GetAppDomain(hostname)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if domain.AppID != app.ID {
		s.writeStoreError(w, store.ErrNotFound)
		return
	}
	if strings.TrimSpace(req.DNSMode) != "" {
		if dnsMode := model.NormalizeAppDomainDNSMode(req.DNSMode); dnsMode != "" {
			domain.DNSMode = dnsMode
		}
	} else {
		domain = s.applicationDomainDNS().InferRelationship(app, domain)
	}
	domain, err = s.applicationDomainDNS().EnsureRelationship(principal.ActorID, app, domain, req.Overwrite)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}

	domain, verified, err := s.applicationDomainDNS().VerifyAndPersist(r.Context(), app, domain)
	if err != nil {
		httpx.WriteError(w, http.StatusBadGateway, err.Error())
		return
	}
	if verified && domain.Status == model.AppDomainStatusVerified {
		now := time.Now().UTC()
		if certErr := s.usableSharedTLSCertificate(domain, now); certErr == nil {
			domain.TLSStatus = model.AppDomainTLSStatusReady
			domain.TLSLastMessage = ""
			domain.TLSLastCheckedAt = &now
			domain.TLSReadyAt = &now
			if stored, putErr := s.store.PutAppDomain(domain); putErr == nil {
				domain = stored
			} else {
				s.writeStoreError(w, putErr)
				return
			}
		} else if !errors.Is(certErr, store.ErrNotFound) && !errors.Is(certErr, tlscertificate.ErrInvalid) {
			s.writeStoreError(w, certErr)
			return
		} else {
			domain.TLSStatus = model.AppDomainTLSStatusPending
			domain.TLSLastMessage = certErr.Error()
			if errors.Is(certErr, store.ErrNotFound) {
				domain.TLSLastMessage = "waiting for shared edge certificate bundle"
			}
			domain.TLSLastCheckedAt = &now
			domain.TLSReadyAt = nil
			if stored, putErr := s.store.PutAppDomain(domain); putErr == nil {
				domain = stored
			} else {
				s.writeStoreError(w, putErr)
				return
			}
		}
	}

	diagnosis := s.buildAppDomainDiagnosis(r.Context(), app, domain)
	s.appendAudit(principal, "app.domain.repair", "app", app.ID, app.TenantID, map[string]string{"hostname": domain.Hostname})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"domain":    domain,
		"diagnosis": diagnosis,
	})
}

func (s *Server) handleDeleteAppDomain(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("app.write") {
		httpx.WriteError(w, http.StatusForbidden, "missing app.write scope")
		return
	}
	app, allowed := s.loadAuthorizedAppMetadata(w, r, principal)
	if !allowed {
		return
	}
	hostname := normalizeExternalAppDomain(r.URL.Query().Get("hostname"))
	if hostname == "" {
		httpx.WriteError(w, http.StatusBadRequest, "hostname is required")
		return
	}
	domain, err := s.store.DeleteAppDomain(app.ID, hostname)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if domain.DNSMode == model.AppDomainDNSModeManaged && strings.TrimSpace(domain.DNSZoneID) != "" {
		if _, deleteErr := s.store.DeleteDNSRecordsBySourceRef(domain.DNSZoneID, model.DNSRecordSourceAppDomain, "app_domain", domain.Hostname); deleteErr != nil && s.log != nil {
			s.log.Printf("delete managed DNS records for app domain failed; hostname=%s zone_id=%s err=%v", domain.Hostname, domain.DNSZoneID, deleteErr)
		}
	}
	s.appendAudit(principal, "app.domain.delete", "app", app.ID, app.TenantID, map[string]string{"hostname": domain.Hostname})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"domain": domain})
}

func (s *Server) handleEdgeTLSAsk(w http.ResponseWriter, r *http.Request) {
	if !s.authorizeEdgeToken(w, r) {
		return
	}
	hostname := normalizeExternalAppDomain(r.URL.Query().Get("domain"))
	if hostname == "" {
		httpx.WriteError(w, http.StatusBadRequest, "domain is required")
		return
	}
	if allowed, found, err := s.edgeTLSAskFromVerifiedArtifact(hostname); err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, "verified TLS artifact is unavailable")
		return
	} else if found {
		if allowed {
			writeEdgeTLSAskOK(w)
			return
		}
		httpx.WriteError(w, http.StatusForbidden, "forbidden")
		return
	}
	domain, err := s.store.GetAppDomain(hostname)
	if err != nil {
		if err == store.ErrNotFound {
			httpx.WriteError(w, http.StatusForbidden, "forbidden")
			return
		}
		httpx.WriteError(w, http.StatusInternalServerError, "domain lookup failed")
		return
	}
	if domain.Status == model.AppDomainStatusVerified && domain.DNSStatus == model.AppDomainDNSStatusReady {
		writeEdgeTLSAskOK(w)
		return
	}
	app, err := s.store.GetApp(domain.AppID)
	if err != nil {
		if err == store.ErrNotFound {
			httpx.WriteError(w, http.StatusForbidden, "forbidden")
			return
		}
		httpx.WriteError(w, http.StatusInternalServerError, "app lookup failed")
		return
	}
	_, verified, err := s.applicationDomainDNS().VerifyAndPersist(r.Context(), app, domain)
	if err != nil {
		httpx.WriteError(w, http.StatusBadGateway, "verification failed")
		return
	}
	if !verified {
		httpx.WriteError(w, http.StatusForbidden, "forbidden")
		return
	}
	writeEdgeTLSAskOK(w)
}

func (s *Server) edgeTLSAskFromVerifiedArtifact(hostname string) (allowed, found bool, err error) {
	artifact, found, err := s.verifiedPlatformArtifactForScope(model.PlatformArtifactKindCaddyRouteConfig, "global")
	if err != nil || !found {
		return false, found, err
	}
	raw, err := json.Marshal(artifact.Content["certificates"])
	if err != nil {
		return false, true, err
	}
	var certificates []platformconfig.TLSIntent
	if err := json.Unmarshal(raw, &certificates); err != nil {
		return false, true, err
	}
	for _, certificate := range certificates {
		if normalizeExternalAppDomain(certificate.Hostname) == hostname {
			return true, true, nil
		}
	}
	return false, true, nil
}

func writeEdgeTLSAskOK(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/plain")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (s *Server) handleEdgeDomains(w http.ResponseWriter, r *http.Request) {
	if !s.authorizeEdgeToken(w, r) {
		return
	}
	domains, err := s.store.ListVerifiedAppDomains()
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	type edgeDomain struct {
		Hostname string `json:"hostname"`
	}
	filtered := make([]edgeDomain, 0, len(domains))
	for _, domain := range domains {
		if !s.managedEdgeCustomDomain(domain.Hostname) {
			continue
		}
		filtered = append(filtered, edgeDomain{Hostname: domain.Hostname})
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"domains": filtered})
}

func (s *Server) handleGetEdgeTLSCertificateBundle(w http.ResponseWriter, r *http.Request) {
	if !s.authorizeEdgeToken(w, r) {
		return
	}
	hostname := normalizeExternalAppDomain(r.PathValue("hostname"))
	if hostname == "" {
		httpx.WriteError(w, http.StatusBadRequest, "hostname is required")
		return
	}
	if !s.managedEdgeCustomDomain(hostname) {
		httpx.WriteError(w, http.StatusBadRequest, "hostname is not a managed edge custom domain")
		return
	}
	domain, err := s.store.GetAppDomain(hostname)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if domain.Status != model.AppDomainStatusVerified {
		httpx.WriteError(w, http.StatusConflict, "domain is not verified")
		return
	}
	cert, err := s.store.GetEdgeTLSCertificate(hostname)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"certificate": cert})
}

func (s *Server) handlePutEdgeTLSCertificateBundle(w http.ResponseWriter, r *http.Request) {
	authContext, ok := s.authorizeEdgeRequest(w, r)
	if !ok {
		return
	}
	hostname := normalizeExternalAppDomain(r.PathValue("hostname"))
	if hostname == "" {
		httpx.WriteError(w, http.StatusBadRequest, "hostname is required")
		return
	}
	if !s.managedEdgeCustomDomain(hostname) {
		httpx.WriteError(w, http.StatusBadRequest, "hostname is not a managed edge custom domain")
		return
	}
	var req edgeTLSCertificateBundleRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	domain, err := s.store.GetAppDomain(hostname)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if domain.Status != model.AppDomainStatusVerified {
		httpx.WriteError(w, http.StatusConflict, "domain is not verified")
		return
	}
	cert, err := s.validateEdgeTLSCertificateBundle(hostname, domain, authContext, req)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	cert, err = s.store.PutEdgeTLSCertificate(cert)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}

	now := time.Now().UTC()
	domain.TLSStatus = model.AppDomainTLSStatusReady
	domain.TLSLastMessage = ""
	domain.TLSLastCheckedAt = &now
	domain.TLSReadyAt = &now
	domain, err = s.store.PutAppDomain(domain)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"certificate": cert,
		"domain":      domain,
	})
}

func (s *Server) handleEdgeDomainTLSReport(w http.ResponseWriter, r *http.Request) {
	authContext, ok := s.authorizeEdgeRequest(w, r)
	if !ok {
		return
	}

	var req edgeDomainTLSReportRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	hostname := normalizeExternalAppDomain(req.Hostname)
	if hostname == "" {
		httpx.WriteError(w, http.StatusBadRequest, "hostname is required")
		return
	}
	if !s.managedEdgeCustomDomain(hostname) {
		httpx.WriteError(w, http.StatusBadRequest, "hostname is not a managed edge custom domain")
		return
	}
	tlsStatus := model.NormalizeAppDomainTLSStatus(req.TLSStatus)
	if tlsStatus == "" {
		httpx.WriteError(w, http.StatusBadRequest, "tls_status must be pending, ready, or error")
		return
	}

	domain, err := s.store.GetAppDomain(hostname)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if domain.Status != model.AppDomainStatusVerified {
		httpx.WriteError(w, http.StatusConflict, "domain is not verified")
		return
	}

	now := time.Now().UTC()
	if tlsStatus == model.AppDomainTLSStatusReady {
		if strings.TrimSpace(req.CertificatePEM) != "" || strings.TrimSpace(req.PrivateKeyPEM) != "" {
			cert, certErr := s.validateEdgeTLSCertificateBundle(hostname, domain, authContext, edgeTLSCertificateBundleRequest{
				CertificatePEM: req.CertificatePEM,
				PrivateKeyPEM:  req.PrivateKeyPEM,
				MetadataJSON:   req.MetadataJSON,
				IssuerStorage:  req.IssuerStorage,
			})
			if certErr != nil {
				httpx.WriteError(w, http.StatusBadRequest, certErr.Error())
				return
			}
			if _, certErr = s.store.PutEdgeTLSCertificate(cert); certErr != nil {
				s.writeStoreError(w, certErr)
				return
			}
		}
	}
	if certErr := s.usableSharedTLSCertificate(domain, now); certErr != nil {
		if !errors.Is(certErr, store.ErrNotFound) && !errors.Is(certErr, tlscertificate.ErrInvalid) {
			s.writeStoreError(w, certErr)
			return
		}
		if tlsStatus == model.AppDomainTLSStatusReady {
			tlsStatus = model.AppDomainTLSStatusPending
		}
		if errors.Is(certErr, tlscertificate.ErrInvalid) {
			req.TLSLastMessage = certErr.Error()
		} else if strings.TrimSpace(req.TLSLastMessage) == "" {
			req.TLSLastMessage = "waiting for shared edge certificate bundle"
		}
	} else {
		tlsStatus = model.AppDomainTLSStatusReady
		req.TLSLastMessage = ""
	}
	domain.TLSStatus = tlsStatus
	domain.TLSLastMessage = strings.TrimSpace(req.TLSLastMessage)
	domain.TLSLastCheckedAt = &now
	switch tlsStatus {
	case model.AppDomainTLSStatusReady:
		domain.TLSLastMessage = ""
		if domain.TLSReadyAt == nil {
			domain.TLSReadyAt = &now
		}
	default:
		domain.TLSReadyAt = nil
	}

	domain, err = s.store.PutAppDomain(domain)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"domain": domain})
}

func (s *Server) inspectAppDomainAvailability(app model.App, raw string, allowPlatformRoot bool) (appDomainAvailability, *model.AppDomain, error) {
	availability := appDomainAvailability{Input: strings.TrimSpace(raw)}
	hostname, reason := s.normalizeRequestedCustomDomain(raw, allowPlatformRoot)
	availability.Hostname = hostname
	if reason != "" {
		availability.Reason = reason
		return availability, nil, nil
	}
	availability.Valid = true

	existingDomain, err := s.store.GetAppDomain(hostname)
	switch {
	case err == nil:
		if existingDomain.AppID == app.ID {
			availability.Available = true
			availability.Current = existingDomain.Status == model.AppDomainStatusVerified
			return availability, &existingDomain, nil
		}
		availability.Reason = "hostname is already in use"
		return availability, nil, nil
	case err != nil && err != store.ErrNotFound:
		return availability, nil, err
	}

	owner, err := s.store.GetAppByHostname(hostname)
	switch {
	case err == nil:
		if owner.ID == app.ID {
			availability.Available = true
			availability.Current = true
			return availability, nil, nil
		}
		availability.Reason = "hostname is already in use"
		return availability, nil, nil
	case err != nil && err != store.ErrNotFound:
		return availability, nil, err
	}

	availability.Available = true
	return availability, nil, nil
}

func (s *Server) normalizeRequestedCustomDomain(raw string, allowPlatformRoot bool) (string, string) {
	hostname := normalizeExternalAppDomain(raw)
	if hostname == "" {
		return "", "hostname is required"
	}
	if net.ParseIP(hostname) != nil {
		return "", "hostname must be a domain name"
	}
	if strings.HasPrefix(hostname, "*.") {
		return "", "wildcard hostnames are not supported"
	}
	if s.isReservedAppHostname(hostname) {
		return "", "hostname is reserved"
	}
	appBase := normalizeExternalAppDomain(s.appBaseDomain)
	customBase := normalizeExternalAppDomain(s.customDomainBaseDomain)
	allowExactPlatformRoot := allowPlatformRoot && appBase != "" && hostname == appBase
	if appBase != "" {
		if (hostname == appBase && !allowExactPlatformRoot) || strings.HasSuffix(hostname, "."+appBase) {
			return "", "platform-managed hostnames must be updated through the app route endpoint"
		}
	}
	if customBase != "" {
		exactCustomTargetRootAllowed := allowExactPlatformRoot && customBase == appBase && hostname == customBase
		if (hostname == customBase && !exactCustomTargetRootAllowed) || strings.HasSuffix(hostname, "."+customBase) {
			return "", "hostname is reserved for Fugue custom-domain targets"
		}
	}
	labels := strings.Split(hostname, ".")
	if len(labels) < 2 {
		return "", "hostname must be a fully-qualified domain name"
	}
	for _, label := range labels {
		if !appRouteLabelPattern.MatchString(label) {
			return "", "hostname must use lowercase letters, numbers, or hyphens"
		}
	}
	return hostname, ""
}

func (s *Server) applicationDomainDNS() applicationdns.Service {
	return applicationdns.Service{
		Records: s.store, Resolver: s.dnsResolver,
		PrimaryTarget: s.primaryCustomDomainTarget, Targets: s.customDomainTargets,
		RecordTTL: defaultEdgeDNSTTL, CheckCertificate: s.usableSharedTLSCertificate,
	}
}

func (s *Server) refreshAppDomainsForRead(ctx context.Context, app model.App, domains []model.AppDomain) []model.AppDomain {
	if len(domains) == 0 {
		return domains
	}
	now := time.Now().UTC()
	out := append([]model.AppDomain(nil), domains...)
	for index, domain := range out {
		out[index] = s.refreshAppDomainForReadAt(ctx, app, domain, now)
	}
	return out
}

func (s *Server) refreshAppDomainForRead(ctx context.Context, app model.App, domain model.AppDomain) model.AppDomain {
	return s.refreshAppDomainForReadAt(ctx, app, domain, time.Now().UTC())
}

func (s *Server) refreshAppDomainForReadAt(ctx context.Context, app model.App, domain model.AppDomain, now time.Time) model.AppDomain {
	if !applicationdns.ShouldRefreshOnRead(domain, now) {
		return domain
	}
	updated, _, err := s.applicationDomainDNS().VerifyAndPersist(ctx, app, domain)
	if err != nil {
		if s.log != nil {
			s.log.Printf("app domain read refresh failed; app_id=%s hostname=%s err=%v", app.ID, domain.Hostname, err)
		}
		return domain
	}
	return updated
}

func (s *Server) validateEdgeTLSCertificateBundle(hostname string, domain model.AppDomain, authContext edgeAuthContext, req edgeTLSCertificateBundleRequest) (model.EdgeTLSCertificate, error) {
	hostname = normalizeExternalAppDomain(hostname)
	certPEM := strings.TrimSpace(req.CertificatePEM)
	keyPEM := strings.TrimSpace(req.PrivateKeyPEM)
	if hostname == "" || certPEM == "" || keyPEM == "" {
		return model.EdgeTLSCertificate{}, fmt.Errorf("hostname, certificate_pem, and private_key_pem are required")
	}
	leaf, err := tlscertificate.Validate(hostname, certPEM, keyPEM, time.Now().UTC())
	if err != nil {
		return model.EdgeTLSCertificate{}, err
	}
	notAfter := leaf.NotAfter.UTC()
	sum := sha256.Sum256(leaf.Raw)
	cert := model.EdgeTLSCertificate{
		Hostname:              hostname,
		TenantID:              domain.TenantID,
		AppID:                 domain.AppID,
		CertificatePEM:        certPEM,
		PrivateKeyPEM:         keyPEM,
		MetadataJSON:          strings.TrimSpace(req.MetadataJSON),
		IssuerStorage:         strings.Trim(strings.TrimSpace(req.IssuerStorage), "/"),
		CertificateSHA256:     hex.EncodeToString(sum[:]),
		NotAfter:              &notAfter,
		UploadedByEdgeID:      authContext.EdgeID(),
		UploadedByEdgeGroupID: authContext.GroupID(),
	}
	return cert, nil
}

func (s *Server) buildAppDomainDiagnosis(ctx context.Context, app model.App, domain model.AppDomain) appDomainDiagnosis {
	targets := s.customDomainTargets(app, domain.RouteTarget)
	domain = s.applicationDomainDNS().InferRelationship(app, domain)
	observation := applicationdns.Observation{}
	switch model.NormalizeAppDomainDNSMode(domain.DNSMode) {
	case model.AppDomainDNSModeManaged, model.AppDomainDNSModeManual:
		evaluated, evaluatedObservation, err := s.applicationDomainDNS().Evaluate(ctx, app, domain)
		if err != nil {
			observation = applicationdns.Observation{Message: err.Error()}
		} else {
			domain = evaluated
			observation = evaluatedObservation
		}
	default:
		var err error
		observation, err = s.applicationDomainDNS().InspectExternal(ctx, domain.Hostname, targets)
		if err != nil {
			observation = applicationdns.Observation{Message: err.Error()}
		}
	}
	certSummary := appDomainTLSCertificateSummary{}
	cert, certificateErr := s.store.GetEdgeTLSCertificate(domain.Hostname)
	if certificateErr == nil {
		updatedAt := cert.UpdatedAt
		certSummary = appDomainTLSCertificateSummary{
			Present:               true,
			CertificateSHA256:     cert.CertificateSHA256,
			NotAfter:              cert.NotAfter,
			IssuerStorage:         cert.IssuerStorage,
			UploadedByEdgeID:      cert.UploadedByEdgeID,
			UploadedByEdgeGroupID: cert.UploadedByEdgeGroupID,
			UpdatedAt:             &updatedAt,
		}
		certificateErr = validateSharedTLSCertificate(domain, cert, time.Now().UTC())
	}

	certificateUsable := certificateErr == nil
	certificateMessage := ""
	if certificateErr != nil {
		certificateMessage = "shared TLS certificate state unavailable"
		if errors.Is(certificateErr, store.ErrNotFound) {
			certificateMessage = "waiting for an edge node to upload the shared certificate bundle"
		}
		if errors.Is(certificateErr, tlscertificate.ErrInvalid) {
			certificateMessage = certificateErr.Error()
		}
	}
	checks := []appDomainDiagnosticCheck{
		{
			Name:    "dns_record",
			Status:  appDomainCheckStatus(observation.Verified),
			Message: observation.Message,
		},
		{
			Name:       "domain_verified",
			Status:     appDomainCheckStatus(domain.Status == model.AppDomainStatusVerified),
			Message:    domain.LastMessage,
			Repairable: domain.Status != model.AppDomainStatusVerified,
		},
		{
			Name:    "shared_tls_certificate",
			Status:  appDomainCheckStatus(certificateUsable),
			Message: certificateMessage,
		},
		{
			Name:       "tls_ready",
			Status:     appDomainCheckStatus(certificateUsable && domain.TLSStatus == model.AppDomainTLSStatusReady),
			Message:    domain.TLSLastMessage,
			Repairable: domain.Status == model.AppDomainStatusVerified && certificateUsable && domain.TLSStatus != model.AppDomainTLSStatusReady,
		},
	}
	configurationReady := domain.Status == model.AppDomainStatusVerified && domain.DNSStatus == model.AppDomainDNSStatusReady && certificateUsable && domain.TLSStatus == model.AppDomainTLSStatusReady
	if configurationReady && app.Spec.Replicas > 0 {
		app = s.overlayManagedAppStatus(ctx, app)
	}
	checks = append(checks, appDomainRouteActivityCheck(app, configurationReady, time.Now().UTC()))

	actions := make([]string, 0, 3)
	if !observation.Verified && observation.Message != "" {
		actions = append(actions, observation.Message)
	}
	if domain.Status == model.AppDomainStatusVerified && !certificateUsable {
		actions = append(actions, "wait for an edge node to complete TLS issuance and upload the shared certificate bundle")
	}
	if domain.Status == model.AppDomainStatusVerified && certificateUsable && domain.TLSStatus != model.AppDomainTLSStatusReady {
		actions = append(actions, "run domain repair to promote the verified shared certificate to ready")
	}
	return appDomainDiagnosis{
		Domain:               domain,
		DNSTargets:           targets,
		DNSObservation:       observation,
		SharedTLSCertificate: certSummary,
		Checks:               checks,
		RecommendedActions:   actions,
	}
}

func appDomainRouteActivityCheck(app model.App, configurationReady bool, now time.Time) appDomainDiagnosticCheck {
	check := appDomainDiagnosticCheck{Name: "route_active", Status: "fail"}
	if app.Spec.Replicas == 0 {
		check.Message = "application is stopped by desired replicas = 0"
		return check
	}
	if !configurationReady {
		check.Message = "domain DNS or TLS configuration is not ready"
		return check
	}
	if appUsesKnownNonHTTPRouteProtocol(app) {
		check.Message = "application service protocol does not support HTTP routing"
		return check
	}
	if appobservation.ReadyForServing(app, now) {
		check.Status = "pass"
		return check
	}
	if !appobservation.StatusFresh(app.ObservedStatus, now) {
		check.Status = "unknown"
		check.Message = "fresh application runtime evidence is unavailable"
		return check
	}
	check.Message = firstNonEmpty(app.ObservedStatus.Message, "application runtime has not demonstrated current serving readiness")
	return check
}

func appDomainCheckStatus(ok bool) string {
	if ok {
		return "pass"
	}
	return "fail"
}

func (s *Server) customDomainTargets(app model.App, legacyTargets ...string) []string {
	return s.legacyApplicationDomains().customDomainTargets(app, legacyTargets...)
}

func (cfg applicationDomainConfig) customDomainTargets(app model.App, legacyTargets ...string) []string {
	targets := make([]string, 0, 2+len(legacyTargets))
	if host := cfg.dedicatedCustomDomainTarget(app); host != "" {
		targets = append(targets, host)
	}
	if app.Route != nil {
		if host := normalizeExternalAppDomain(app.Route.Hostname); host != "" {
			targets = append(targets, host)
		}
	}
	targets = append(targets, legacyTargets...)
	return applicationdns.UniqueHostnames(targets...)
}

func (s *Server) primaryCustomDomainTarget(app model.App) string {
	return s.legacyApplicationDomains().primaryCustomDomainTarget(app)
}

func (cfg applicationDomainConfig) primaryCustomDomainTarget(app model.App) string {
	if host := cfg.dedicatedCustomDomainTarget(app); host != "" {
		return host
	}
	targets := cfg.customDomainTargets(app)
	if len(targets) == 0 {
		return ""
	}
	return targets[0]
}

func (cfg applicationDomainConfig) dedicatedCustomDomainTarget(app model.App) string {
	base := normalizeExternalAppDomain(cfg.CustomDomainBaseDomain)
	if base == "" {
		return ""
	}
	label := stableCustomDomainTargetLabel(app)
	if label == "" {
		return ""
	}
	return label + "." + base
}

func stableCustomDomainTargetLabel(app model.App) string {
	appID := strings.TrimSpace(strings.ToLower(app.ID))
	tenantID := strings.TrimSpace(strings.ToLower(app.TenantID))
	if appID == "" || tenantID == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(tenantID + ":" + appID))
	return "d-" + hex.EncodeToString(sum[:10])
}

func normalizeExternalAppDomain(raw string) string {
	return applicationdns.NormalizeHostname(raw)
}

func defaultCustomDomainBaseDomain(appBaseDomain string) string {
	base := normalizeExternalAppDomain(appBaseDomain)
	if base == "" {
		return ""
	}
	return "dns." + base
}

func (s *Server) managedEdgeCustomDomain(hostname string) bool {
	return s.legacyApplicationDomains().managedEdgeCustomDomain(hostname)
}

func (cfg applicationDomainConfig) managedEdgeCustomDomain(hostname string) bool {
	hostname = normalizeExternalAppDomain(hostname)
	if hostname == "" {
		return false
	}
	if cfg.isReservedAppHostname(hostname) {
		return false
	}
	appBase := normalizeExternalAppDomain(cfg.AppBaseDomain)
	if appBase != "" && hostname != appBase && strings.HasSuffix(hostname, "."+appBase) {
		return false
	}
	customBase := normalizeExternalAppDomain(cfg.CustomDomainBaseDomain)
	if customBase != "" && (hostname == customBase || strings.HasSuffix(hostname, "."+customBase)) {
		return false
	}
	return true
}

func (s *Server) authorizeEdgeToken(w http.ResponseWriter, r *http.Request) bool {
	if s.store == nil {
		httpx.WriteError(w, http.StatusNotFound, "edge endpoints are disabled")
		return false
	}
	_, ok := s.authorizeEdgeRequest(w, r)
	return ok
}

func strconvFormatBool(value bool) string {
	if value {
		return "true"
	}
	return "false"
}

// Certificate existence and historical ready state are not validity evidence.
func (s *Server) usableSharedTLSCertificate(domain model.AppDomain, now time.Time) error {
	cert, err := s.store.GetEdgeTLSCertificate(domain.Hostname)
	if err != nil {
		return err
	}
	return validateSharedTLSCertificate(domain, cert, now)
}

func validateSharedTLSCertificate(domain model.AppDomain, cert model.EdgeTLSCertificate, now time.Time) error {
	if cert.Hostname != domain.Hostname || cert.AppID != domain.AppID || cert.TenantID != domain.TenantID {
		return fmt.Errorf("%w: owner mismatch", tlscertificate.ErrInvalid)
	}
	_, err := tlscertificate.Validate(domain.Hostname, cert.CertificatePEM, cert.PrivateKeyPEM, now)
	return err
}
