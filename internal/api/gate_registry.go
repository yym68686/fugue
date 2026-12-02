package api

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"fugue/internal/gatepolicy"
	"fugue/internal/httpx"
	"fugue/internal/model"
)

func (s *Server) handleListGatePolicies(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() {
		httpx.WriteError(w, http.StatusForbidden, "platform admin required")
		return
	}
	policies := s.gatePolicyRegistry()
	httpx.WriteJSON(w, http.StatusOK, model.GatePolicyListResponse{Policies: policies, GeneratedAt: time.Now().UTC()})
}

func (s *Server) handleGetGatePolicy(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() {
		httpx.WriteError(w, http.StatusForbidden, "platform admin required")
		return
	}
	policy, ok := gatePolicyByID(s.gatePolicyRegistry(), r.PathValue("gate_id"))
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "gate policy not found")
		return
	}
	httpx.WriteJSON(w, http.StatusOK, model.GatePolicyResponse{Policy: policy})
}

func (s *Server) handlePromoteGatePolicy(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() {
		httpx.WriteError(w, http.StatusForbidden, "platform admin required")
		return
	}
	var req model.GatePolicyPromoteRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	mode := gatepolicy.NormalizeMode(req.Mode)
	if mode == "" {
		httpx.WriteError(w, http.StatusBadRequest, "mode must be one of shadow, canary, enforced, disabled")
		return
	}
	policies := s.gatePolicyRegistry()
	index := gatepolicy.Index(policies, r.PathValue("gate_id"))
	if index < 0 {
		httpx.WriteError(w, http.StatusNotFound, "gate policy not found")
		return
	}
	if mode == model.GatePolicyModeEnforced && strings.TrimSpace(req.Reason) == "" {
		httpx.WriteError(w, http.StatusBadRequest, "reason is required when promoting a gate to enforced")
		return
	}
	now := time.Now().UTC()
	policies[index].Mode = mode
	policies[index].UpdatedAt = now
	policies[index].UpdatedBy = principal.ActorID
	policies[index].PromotionReason = strings.TrimSpace(req.Reason)
	if strings.TrimSpace(req.IntroducedByRelease) != "" {
		policies[index].IntroducedByRelease = strings.TrimSpace(req.IntroducedByRelease)
	}
	if len(req.CanaryScopes) > 0 {
		policies[index].CanaryFailureDomains = uniqueSortedStrings(req.CanaryScopes)
	}
	if policies[index].SoakStartedAt == nil && mode != model.GatePolicyModeShadow {
		start := now
		policies[index].SoakStartedAt = &start
	}
	content := map[string]any{
		"version":    "v1",
		"policies":   policies,
		"updated_at": now,
	}
	artifact, err := s.store.CreatePlatformArtifact(model.PlatformArtifact{
		ArtifactKind: model.PlatformArtifactKindGatePolicyRegistry,
		Scope:        model.PlatformArtifactScope{ScopeType: "global"},
		Generation:   fmt.Sprintf("gate_policy_registry_%d", now.Unix()),
		Content:      content,
		Metadata: map[string]string{
			"gate_id": policies[index].ID,
			"mode":    mode,
			"reason":  strings.TrimSpace(req.Reason),
		},
		CreatedByType: principal.ActorType,
		CreatedByID:   principal.ActorID,
	})
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	results := validatePlatformArtifactDraft(artifact)
	if !platformArtifactValidationPass(results) {
		artifact, _ = s.store.ValidatePlatformArtifact(artifact.ID, results)
		httpx.WriteJSON(w, http.StatusConflict, model.PlatformArtifactValidationResponse{Artifact: artifact, Results: results, Pass: false, DryRun: false})
		return
	}
	artifact, err = s.store.ValidatePlatformArtifact(artifact.ID, results)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	releaseChannel := model.PlatformArtifactReleaseChannelFull
	if currentLKG, lkgErr := s.store.GetPlatformLKG(model.PlatformArtifactKindGatePolicyRegistry, "global"); lkgErr != nil {
		s.writeStoreError(w, lkgErr)
		return
	} else if currentLKG == nil {
		releaseChannel = model.PlatformArtifactReleaseChannelShadow
	}
	artifact, release, message, lkg, err := s.store.ReleasePlatformArtifact(artifact.ID, model.PlatformArtifactReleaseRequest{
		ReleaseChannel: releaseChannel,
		Reason:         firstNonEmpty(strings.TrimSpace(req.Reason), "gate policy promotion"),
	}, principal)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	s.appendAudit(principal, "gate_policy.promote", "gate_policy", policies[index].ID, "", map[string]string{
		"mode":       mode,
		"reason":     strings.TrimSpace(req.Reason),
		"generation": artifact.Generation,
	})
	httpx.WriteJSON(w, http.StatusOK, model.GatePolicyPromotionResponse{
		Policy:   policies[index],
		Artifact: artifact,
		Release:  release,
		Message:  message,
		LKG:      lkg,
	})
}

func (s *Server) gatePolicyRegistry() []model.GatePolicy {
	artifact, _, _ := s.verifiedPlatformArtifactForScope(model.PlatformArtifactKindGatePolicyRegistry, "global")
	return gatepolicy.Resolve(artifact)
}

func gatePolicyValidationResult(artifact model.PlatformArtifact) model.PlatformArtifactValidationResult {
	policies, ok := gatepolicy.FromArtifact(artifact)
	if !ok || len(policies) == 0 {
		return model.PlatformArtifactValidationResult{Name: "invariant.gate_policy_registry", Pass: false, Severity: model.RobustnessSeverityBlockPublish, Message: "gate_policy_registry artifacts must include a non-empty policies array"}
	}
	ids := map[string]struct{}{}
	for _, policy := range policies {
		id := strings.TrimSpace(policy.ID)
		if id == "" {
			return model.PlatformArtifactValidationResult{Name: "invariant.gate_policy_registry", Pass: false, Severity: model.RobustnessSeverityBlockPublish, Message: "gate policy id is required"}
		}
		if _, exists := ids[id]; exists {
			return model.PlatformArtifactValidationResult{Name: "invariant.gate_policy_registry", Pass: false, Severity: model.RobustnessSeverityBlockPublish, Message: "gate policy ids must be unique"}
		}
		ids[id] = struct{}{}
		if gatepolicy.NormalizeMode(policy.Mode) == "" {
			return model.PlatformArtifactValidationResult{Name: "invariant.gate_policy_registry", Pass: false, Severity: model.RobustnessSeverityBlockPublish, Message: "gate policy mode must be shadow, canary, enforced, or disabled", Evidence: map[string]string{"gate_id": id, "mode": policy.Mode}}
		}
		if gatepolicy.NormalizeScope(policy.Scope) == "" {
			return model.PlatformArtifactValidationResult{Name: "invariant.gate_policy_registry", Pass: false, Severity: model.RobustnessSeverityBlockPublish, Message: "gate policy scope is invalid", Evidence: map[string]string{"gate_id": id, "scope": policy.Scope}}
		}
		if gatepolicy.NormalizeMode(policy.Mode) == model.GatePolicyModeEnforced && strings.TrimSpace(policy.KillSwitchEnv) == "" {
			return model.PlatformArtifactValidationResult{Name: "invariant.gate_policy_registry", Pass: false, Severity: model.RobustnessSeverityBlockPublish, Message: "enforced gate policies must declare kill_switch_env", Evidence: map[string]string{"gate_id": id}}
		}
	}
	return model.PlatformArtifactValidationResult{Name: "invariant.gate_policy_registry", Pass: true, Severity: model.RobustnessSeverityBlockPublish, Message: "gate policies are valid"}
}

func releaseGuardGatePolicyViolations(policies []model.GatePolicy) []string {
	violations := []string{}
	for _, policy := range policies {
		mode := gatepolicy.NormalizeMode(policy.Mode)
		if mode == "" {
			violations = append(violations, fmt.Sprintf("gate %s has invalid mode %q", policy.ID, policy.Mode))
			continue
		}
		if gatepolicy.NormalizeScope(policy.Scope) == "" {
			violations = append(violations, fmt.Sprintf("gate %s has invalid scope %q", policy.ID, policy.Scope))
		}
		if (mode == model.GatePolicyModeCanary || mode == model.GatePolicyModeEnforced) && strings.TrimSpace(policy.KillSwitchEnv) == "" {
			violations = append(violations, fmt.Sprintf("gate %s is %s without kill_switch_env", policy.ID, mode))
		}
		if mode == model.GatePolicyModeCanary && len(policy.CanaryFailureDomains) == 0 && policy.Scope != model.GatePolicyScopeCluster {
			violations = append(violations, fmt.Sprintf("gate %s is canary without canary_failure_domains", policy.ID))
		}
		if mode == model.GatePolicyModeEnforced && strings.TrimSpace(policy.RunbookRef) == "" {
			violations = append(violations, fmt.Sprintf("gate %s is enforced without runbook_ref", policy.ID))
		}
	}
	return violations
}

func gatePolicyByID(policies []model.GatePolicy, id string) (model.GatePolicy, bool) {
	return gatepolicy.ByID(policies, id)
}
