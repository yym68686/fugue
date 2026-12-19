package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strings"

	"fugue/internal/httpx"
	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
	"fugue/internal/store"
	"k8s.io/apimachinery/pkg/api/resource"
)

func (s *Server) handlePatchApp(w http.ResponseWriter, r *http.Request) {
	principal, ok := requireAppWriteOrDeploy(w, r)
	if !ok {
		return
	}
	app, allowed := s.loadAuthorizedApp(w, r, principal)
	if !allowed {
		return
	}

	var req struct {
		ImageMirrorLimit              *int                            `json:"image_mirror_limit"`
		StartupCommand                *string                         `json:"startup_command,omitempty"`
		PersistentStorage             *model.AppPersistentStorageSpec `json:"persistent_storage,omitempty"`
		VolumeReplication             *model.AppVolumeReplicationSpec `json:"volume_replication,omitempty"`
		RightSizing                   *model.AppRightSizingSpec       `json:"right_sizing,omitempty"`
		NodeLoss                      *model.AppNodeLossPolicy        `json:"node_loss,omitempty"`
		TerminationGracePeriodSeconds *int64                          `json:"termination_grace_period_seconds,omitempty"`
	}
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.RightSizing != nil && !canManageServiceResources(principal) {
		writeManagedResourceForbidden(w)
		return
	}
	if req.NodeLoss == nil && req.ImageMirrorLimit == nil && req.StartupCommand == nil && req.PersistentStorage == nil && req.VolumeReplication == nil && req.RightSizing == nil && req.TerminationGracePeriodSeconds == nil {
		httpx.WriteError(w, http.StatusBadRequest, "image_mirror_limit, startup_command, persistent_storage, volume_replication, right_sizing, node_loss, or termination_grace_period_seconds is required")
		return
	}
	if req.ImageMirrorLimit != nil && *req.ImageMirrorLimit < 0 {
		httpx.WriteError(w, http.StatusBadRequest, "image_mirror_limit must be greater than or equal to 0")
		return
	}
	if req.TerminationGracePeriodSeconds != nil &&
		(*req.TerminationGracePeriodSeconds < 0 || *req.TerminationGracePeriodSeconds > model.MaxAppTerminationGracePeriodSeconds) {
		httpx.WriteError(
			w,
			http.StatusBadRequest,
			fmt.Sprintf("termination_grace_period_seconds must be between 0 and %d", model.MaxAppTerminationGracePeriodSeconds),
		)
		return
	}
	if err := model.ValidateAppNodeLossPolicy(req.NodeLoss); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	// Validate storage before synchronous settings are mutated by a combined
	// patch. A rejected shrink must not partially apply the rest of the patch.
	var normalizedPersistentStorage *model.AppPersistentStorageSpec
	if req.PersistentStorage != nil {
		baseline, _, err := s.recoverAppDeployBaseline(app)
		if err != nil {
			s.writeStoreError(w, err)
			return
		}
		if !acceptStorageReservation(w, principal, baseline.PersistentStorage, req.PersistentStorage) {
			return
		}
		requestedStorage := req.PersistentStorage
		if current := baseline.PersistentStorage; current != nil && requestedStorage.StorageReservation != "" && requestedStorage.StorageReservation != current.StorageReservation {
			writeCapacityError(w, sc.NeedsAction())
			return
		}
		if requestedStorage.WriterPolicy != "" && reflect.DeepEqual(*requestedStorage, model.AppPersistentStorageSpec{WriterPolicy: requestedStorage.WriterPolicy}) && baseline.PersistentStorage != nil {
			merged := *baseline.PersistentStorage
			merged.WriterPolicy = requestedStorage.WriterPolicy
			requestedStorage = &merged
		}
		normalizedPersistentStorage, err = s.normalizeImportedPersistentStorage(requestedStorage, baseline.Files)
		if err != nil {
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
		if err := validatePersistentStorageUpdate(baseline.PersistentStorage, normalizedPersistentStorage); err != nil {
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
		if ps := baseline.PersistentStorage; ps.CapacityManaged() {
			if normalizedPersistentStorage == nil {
				writeCapacityError(w, sc.NeedsAction())
				return
			}
			if err := store.PreserveEnrolledStorage(ps, normalizedPersistentStorage); err != nil {
				s.writeStoreError(w, err)
				return
			}
		}
		next := baseline
		next.PersistentStorage = normalizedPersistentStorage
		if req.NodeLoss != nil {
			next.NodeLoss = req.NodeLoss
		}
		if err := model.ValidateAppStorageWriterPolicy(next); err != nil {
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
		if baseline.Replicas > 0 && model.AppUsesExclusiveStorageWriter(baseline) != model.AppUsesExclusiveStorageWriter(next) {
			httpx.WriteError(w, http.StatusConflict, "stop the app before changing its persistent storage writer policy")
			return
		}
	}

	currentApp := app
	responseApp := app
	changed := false
	auditMetadata := map[string]string{}

	if req.ImageMirrorLimit != nil {
		currentLimit := model.EffectiveAppImageMirrorLimit(app.Spec.ImageMirrorLimit)
		nextLimit := model.EffectiveAppImageMirrorLimit(*req.ImageMirrorLimit)
		if currentLimit != nextLimit {
			updatedApp, err := s.store.UpdateAppImageMirrorLimit(app.ID, nextLimit)
			if err != nil {
				s.writeStoreError(w, err)
				return
			}
			currentApp = updatedApp
			responseApp = updatedApp
			changed = true
			auditMetadata["image_mirror_limit"] = httpxValue(nextLimit)

			if nextLimit < currentLimit {
				if err := s.pruneExcessManagedAppImages(r.Context(), updatedApp); err != nil && s.log != nil {
					s.log.Printf("prune excess managed app images for app=%s failed: %v", updatedApp.ID, err)
				}
				s.scheduleTenantBillingImageStorageRefresh(updatedApp.TenantID)
			}
		}
	}

	if req.RightSizing != nil {
		if model.NormalizeAppRightSizingMode(req.RightSizing.Mode) == "" {
			httpx.WriteError(w, http.StatusBadRequest, "right_sizing.mode must be disabled, recommend, or auto")
			return
		}
		normalizedRightSizing := model.NormalizeAppRightSizingSpec(*req.RightSizing)
		if !appRightSizingEqual(currentApp.Spec.RightSizing, &normalizedRightSizing) {
			updatedApp, err := s.store.UpdateAppRightSizing(currentApp.ID, normalizedRightSizing)
			if err != nil {
				s.writeStoreError(w, err)
				return
			}
			currentApp = updatedApp
			responseApp = updatedApp
			changed = true
			auditMetadata["right_sizing"] = normalizedRightSizing.Mode
		}
	}

	var operation *model.Operation
	if req.NodeLoss != nil || req.StartupCommand != nil || req.PersistentStorage != nil || req.VolumeReplication != nil || req.TerminationGracePeriodSeconds != nil {
		spec, source, err := s.recoverAppDeployBaseline(currentApp)
		if err != nil {
			s.writeStoreError(w, err)
			return
		}

		currentCommand := append([]string(nil), spec.Command...)
		currentPersistentStorage := cloneAppSpec(spec).PersistentStorage
		currentVolumeReplication := cloneAppSpec(spec).VolumeReplication
		currentTerminationGracePeriodSeconds := spec.TerminationGracePeriodSeconds
		spec.ImageMirrorLimit = model.EffectiveAppImageMirrorLimit(currentApp.Spec.ImageMirrorLimit)

		deployChanged := false
		if req.NodeLoss != nil {
			before, _ := json.Marshal(spec.NodeLoss)
			after, _ := json.Marshal(req.NodeLoss)
			if string(before) != string(after) {
				spec.NodeLoss = model.CloneAppNodeLossPolicy(req.NodeLoss)
				deployChanged = true
				auditMetadata["node_loss"] = req.NodeLoss.Mode
			}
		}
		if req.StartupCommand != nil {
			applyStartupCommand(&spec, req.StartupCommand)
			if !startupCommandsEqual(currentCommand, spec.Command) {
				deployChanged = true
				if len(spec.Command) == 0 {
					auditMetadata["startup_command"] = "cleared"
				} else {
					auditMetadata["startup_command"] = "set"
				}
			}
		}

		if req.PersistentStorage != nil {
			spec.PersistentStorage = normalizedPersistentStorage
			if !appPersistentStorageEqual(currentPersistentStorage, spec.PersistentStorage) {
				deployChanged = true
				if spec.PersistentStorage == nil {
					auditMetadata["persistent_storage"] = "cleared"
				} else {
					auditMetadata["persistent_storage"] = "set"
				}
			}
		}

		if req.VolumeReplication != nil {
			normalizedVolumeReplication, err := normalizeAppVolumeReplicationSpec(req.VolumeReplication)
			if err != nil {
				httpx.WriteError(w, http.StatusBadRequest, err.Error())
				return
			}
			spec.VolumeReplication = normalizedVolumeReplication
			if !appVolumeReplicationEqual(currentVolumeReplication, spec.VolumeReplication) {
				deployChanged = true
				if spec.VolumeReplication == nil {
					auditMetadata["volume_replication"] = "disabled"
				} else {
					auditMetadata["volume_replication"] = spec.VolumeReplication.Mode
				}
			}
		}

		if req.TerminationGracePeriodSeconds != nil {
			spec.TerminationGracePeriodSeconds = *req.TerminationGracePeriodSeconds
			if currentTerminationGracePeriodSeconds != spec.TerminationGracePeriodSeconds {
				deployChanged = true
				auditMetadata["termination_grace_period_seconds"] = httpxValue(spec.TerminationGracePeriodSeconds)
			}
		}

		if deployChanged {
			op, err := s.store.CreateOperation(model.Operation{
				TenantID:            currentApp.TenantID,
				Type:                model.OperationTypeDeploy,
				RequestedByType:     principal.ActorType,
				RequestedByID:       principal.ActorID,
				AppID:               currentApp.ID,
				DesiredSpec:         &spec,
				DesiredSource:       source,
				DesiredOriginSource: model.AppOriginSource(currentApp),
			})
			if err != nil {
				s.writeStoreError(w, err)
				return
			}
			operation = &op
			changed = true
		}
	}

	if !changed {
		httpx.WriteJSON(w, http.StatusOK, map[string]any{
			"app":             sanitizeAppForAPI(app),
			"already_current": true,
		})
		return
	}

	s.appendAudit(principal, "app.patch", "app", currentApp.ID, currentApp.TenantID, auditMetadata)
	response := map[string]any{
		"app":             sanitizeAppForAPI(responseApp),
		"already_current": false,
	}
	if operation != nil {
		response["operation"] = sanitizeOperationForAPI(*operation)
	}
	httpx.WriteJSON(w, http.StatusOK, response)
}

// Preserve an omitted allocation and reject shrinking the existing PVC before
// an operation is queued. The controller still protects live PVC allocations
// when an older stored intent is smaller than Kubernetes runtime facts.
func validatePersistentStorageUpdate(current, desired *model.AppPersistentStorageSpec) error {
	if desired == nil {
		return nil
	}
	if current != nil {
		if desired.CapacityScope == "" {
			desired.CapacityScope = current.CapacityScope
		}
		if desired.CapacityScope != current.CapacityScope {
			return fmt.Errorf("changing storage ownership requires a reviewed migration")
		}
		if strings.TrimSpace(desired.StorageSize) == "" {
			desired.StorageSize = current.StorageSize
		}
		if desired.StorageReservation == "" {
			desired.StorageReservation = current.StorageReservation
		}
		if desired.WriterPolicy == "" {
			desired.WriterPolicy = current.WriterPolicy
		}
	}
	if strings.TrimSpace(desired.StorageSize) == "" {
		return nil
	}
	desiredSize, err := resource.ParseQuantity(desired.StorageSize)
	if err != nil || desiredSize.Sign() <= 0 {
		return fmt.Errorf("persistent storage size must be a positive Kubernetes quantity")
	}
	if current == nil || strings.TrimSpace(current.StorageSize) == "" {
		return nil
	}
	currentSize, err := resource.ParseQuantity(current.StorageSize)
	if err != nil {
		return fmt.Errorf("invalid current persistent storage size: %w", err)
	}
	if desiredSize.Cmp(currentSize) < 0 {
		return fmt.Errorf("persistent storage cannot be shrunk from %s to %s; create a new claim or keep the current size", current.StorageSize, desired.StorageSize)
	}
	return nil
}

func normalizeAppVolumeReplicationSpec(spec *model.AppVolumeReplicationSpec) (*model.AppVolumeReplicationSpec, error) {
	if spec == nil {
		return nil, nil
	}
	mode, err := model.NormalizeAppVolumeReplicationMode(spec.Mode)
	if err != nil {
		return nil, err
	}
	if mode == model.AppVolumeReplicationModeDisabled {
		return nil, nil
	}
	out := &model.AppVolumeReplicationSpec{
		Mode:     mode,
		Schedule: strings.TrimSpace(spec.Schedule),
	}
	if mode == model.AppVolumeReplicationModeManual && out.Schedule != "" {
		return nil, fmt.Errorf("volume_replication.schedule is only supported when mode is scheduled")
	}
	return out, nil
}

func appRightSizingEqual(left, right *model.AppRightSizingSpec) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return left.Mode == right.Mode &&
		left.WindowHours == right.WindowHours &&
		left.MinSamples == right.MinSamples
}

func appVolumeReplicationEqual(left, right *model.AppVolumeReplicationSpec) bool {
	leftMode := volumeReplicationSpecMode(left)
	rightMode := volumeReplicationSpecMode(right)
	if leftMode != rightMode {
		return false
	}
	if leftMode != model.AppVolumeReplicationModeScheduled {
		return true
	}
	return volumeReplicationSpecSchedule(left) == volumeReplicationSpecSchedule(right)
}

func volumeReplicationSpecMode(spec *model.AppVolumeReplicationSpec) string {
	if spec == nil {
		return model.AppVolumeReplicationModeDisabled
	}
	mode, err := model.NormalizeAppVolumeReplicationMode(spec.Mode)
	if err != nil {
		return ""
	}
	return mode
}

func volumeReplicationSpecSchedule(spec *model.AppVolumeReplicationSpec) string {
	if spec != nil {
		if schedule := strings.TrimSpace(spec.Schedule); schedule != "" {
			return schedule
		}
	}
	return model.DefaultAppVolumeReplicationSchedule
}
