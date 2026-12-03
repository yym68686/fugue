package model

import (
	"crypto/sha256"
	"encoding/hex"
	"time"
)

func IsAppRequestResize(operationType string) bool {
	return operationType == OperationTypeAppCPUResize || operationType == OperationTypeAppMemoryResize
}

func IsAppInPlaceResize(operationType string) bool {
	return IsAppRequestResize(operationType) || operationType == OperationTypeAppMemoryLimitResize
}

const AppMemoryLimitRestoreActor = "app-memory-limit-resize-reconcile"
const AppOOMResizeLookback = 15 * time.Minute

// A termination is the same event across API/controller replicas, regardless of
// the Pod's current readiness, resourceVersion, or next restart count.
func AppMemoryLimitOOMActor(appID, podUID string, finishedAt time.Time) string {
	sum := sha256.Sum256([]byte("app-limit\n" + appID + "\n" + podUID + "\n" + finishedAt.UTC().Format(time.RFC3339Nano)))
	return OperationRequestedByOOMRightSizing + "/" + hex.EncodeToString(sum[:12])
}

func AppMemoryLimitAutoEnabled(spec AppSpec) bool {
	return spec.RightSizing == nil || NormalizeAppRightSizingSpec(*spec.RightSizing).Mode == AppRightSizingModeAuto
}

// The runtime renders an unset memory limit from the template memory request.
func EffectiveAppMemoryLimitMebibytes(spec AppSpec) int64 {
	if spec.Resources == nil {
		return 0
	}
	if spec.Resources.MemoryLimitMebibytes > 0 {
		return spec.Resources.MemoryLimitMebibytes
	}
	if spec.MemoryRequestTemplateMebibytes != nil {
		return *spec.MemoryRequestTemplateMebibytes
	}
	return spec.Resources.MemoryMebibytes
}

const MaxAutomaticAppMemoryLimitMebibytes int64 = 16 * 1024

func NextAutomaticAppMemoryLimitMebibytes(current int64) int64 {
	if current <= 0 || current >= MaxAutomaticAppMemoryLimitMebibytes {
		return current
	}
	return min(MaxAutomaticAppMemoryLimitMebibytes, (max(current+128, current*3/2)+15)/16*16)
}

// PreserveVerifiedAppMemoryRequest prevents older release observations from
// reverting a verified runtime request. Normal releases consume the marker.
func PreserveVerifiedAppMemoryRequest(observed *AppSpec, stored AppSpec) {
	if stored.MemoryRequestTemplateMebibytes == nil || stored.Resources == nil {
		return
	}
	if observed.Resources == nil {
		observed.Resources = CloneResourceSpec(stored.Resources)
	} else {
		observed.Resources = CloneResourceSpec(observed.Resources)
	}
	observed.Resources.MemoryMebibytes = stored.Resources.MemoryMebibytes
	template := *stored.MemoryRequestTemplateMebibytes
	observed.MemoryRequestTemplateMebibytes = &template
}

func PreserveVerifiedAppMemoryLimit(observed *AppSpec, stored AppSpec) {
	if stored.MemoryLimitTemplateMebibytes == nil || stored.Resources == nil {
		return
	}
	if observed.Resources == nil {
		observed.Resources = CloneResourceSpec(stored.Resources)
	} else {
		observed.Resources = CloneResourceSpec(observed.Resources)
	}
	observed.Resources.MemoryLimitMebibytes = stored.Resources.MemoryLimitMebibytes
	template := *stored.MemoryLimitTemplateMebibytes
	observed.MemoryLimitTemplateMebibytes = &template
}
