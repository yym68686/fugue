package store

import (
	"encoding/hex"
	"strings"

	"fugue/internal/model"
)

const oomRightSizingPrefix = model.OperationRequestedByOOMRightSizing + "/"

func isOOMRightSizingActor(op model.Operation) bool {
	actor := strings.TrimSpace(op.RequestedByID)
	return strings.TrimSpace(op.RequestedByType) == model.ActorTypeSystem &&
		(actor == model.OperationRequestedByOOMRightSizing || strings.HasPrefix(actor, oomRightSizingPrefix))
}

// EnqueueOOMRightSizingDeploy can only queue a system deployment with the
// historical event fingerprint. It uses the same app lock, checks and unique
// index as the former general-purpose operation write.
func (s *Store) EnqueueOOMRightSizingDeploy(app model.App, requestID string, spec model.AppSpec, source *model.AppSource) (model.Operation, error) {
	if !validOOMRightSizingID(requestID) {
		return model.Operation{}, ErrInvalidInput
	}
	op, _, err := s.createOperationWithPolicy(model.Operation{
		TenantID:            app.TenantID,
		Type:                model.OperationTypeDeploy,
		RequestedByType:     model.ActorTypeSystem,
		RequestedByID:       requestID,
		AppID:               app.ID,
		DesiredSpec:         &spec,
		DesiredSource:       source,
		DesiredOriginSource: model.AppOriginSource(app),
	}, operationCreatePolicy{AllowOOMRightSizingDeploy: true})
	return op, err
}

func validOOMRightSizingID(requestID string) bool {
	fingerprint, prefixed := strings.CutPrefix(requestID, oomRightSizingPrefix)
	if !prefixed || len(fingerprint) != 24 {
		return false
	}
	if _, err := hex.DecodeString(fingerprint); err != nil || fingerprint != strings.ToLower(fingerprint) {
		return false
	}
	return true
}

func (s *Store) EnqueueOOMAppMemoryLimitResize(app model.App, requestID string) (model.Operation, error) {
	current := model.EffectiveAppMemoryLimitMebibytes(app.Spec)
	target := model.NextAutomaticAppMemoryLimitMebibytes(current)
	if !validOOMRightSizingID(requestID) || target <= current || app.Spec.Resources == nil {
		return model.Operation{}, ErrInvalidInput
	}
	spec := app.Spec.DeepCopy()
	spec.Resources.MemoryLimitMebibytes = target
	op, _, err := s.createOperationWithPolicy(model.Operation{
		TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeAppMemoryLimitResize,
		RequestedByType: model.ActorTypeSystem, RequestedByID: requestID, DesiredSpec: &spec,
	}, operationCreatePolicy{AllowOOMRightSizingDeploy: true, AllowAppMemoryLimitResize: true,
		ExpectedAppSpecHash: model.AppSpecSHA256(app.Spec)})
	return op, err
}
