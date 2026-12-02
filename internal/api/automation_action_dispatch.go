package api

import (
	"errors"
	"strconv"

	"fugue/internal/automationshadow"
	"fugue/internal/model"
	"fugue/internal/store"
)

// prepareAutomationActionDispatch writes an inert WAL record for a trusted evaluation.
func (s *Server) prepareAutomationActionDispatch(
	intent model.AutomationActionIntent,
	observationLayer string,
) (model.AutomationActionDispatch, bool, error) {
	if s == nil || s.store == nil {
		return model.AutomationActionDispatch{}, false, errors.New("automation dispatch store is unavailable")
	}
	dispatcher := automationshadow.Dispatcher{
		Store:        s.store,
		GatePolicies: func() ([]model.GatePolicy, error) { return s.gatePolicyRegistry(), nil },
		AppendAudit:  s.appendAutomationDispatchAudit,
	}
	return dispatcher.Prepare(intent, observationLayer)
}

func (s *Server) appendAutomationDispatchAudit(
	intent model.AutomationActionIntent,
	dispatch model.AutomationActionDispatch,
	observationLayer string,
) {
	s.appendAudit(
		model.Principal{
			ActorType: model.ActorTypeSystem,
			ActorID:   store.AutomationShadowActorID,
			TenantID:  intent.TenantID,
			ProjectID: intent.ProjectID,
			AppID:     intent.Scope.ID,
		},
		"automation.action_dispatch.prepare",
		"automation_action_dispatch",
		dispatch.ID,
		intent.TenantID,
		map[string]string{
			"intent_id":                   intent.ID,
			"app_id":                      intent.Scope.ID,
			"action_type":                 dispatch.ActionType,
			"contract_id":                 dispatch.ContractID,
			"trigger_invariant":           dispatch.TriggerInvariant,
			"status":                      dispatch.Status,
			"effective_mode":              dispatch.SafetyDecision.EffectiveMode,
			"safety_pass":                 strconv.FormatBool(dispatch.SafetyDecision.Pass),
			"production_mutation_allowed": strconv.FormatBool(dispatch.SafetyDecision.ProductionMutationAllowed),
			"fencing_token":               strconv.FormatInt(dispatch.FencingToken, 10),
			"wal_hash":                    dispatch.WALHash,
			"observation_layer":           observationLayer,
			"failure_reasons":             strconv.Itoa(len(dispatch.SafetyDecision.Violations)),
		},
	)
}
