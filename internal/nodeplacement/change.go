package nodeplacement

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"fugue/internal/model"
)

// Revision binds a client's preflight to the same saved grants, suspended
// permissions and physical owner. Heartbeat and inventory times are unrelated.
func Revision(machine model.Machine) string {
	raw, _ := json.Marshal(struct {
		Machine, Runtime string
		Policy           model.MachinePolicy
		Receipt          model.PolicyReceipt
	}{machine.ID, machine.RuntimeID, machine.Policy, machine.PolicyReceipt})
	return fmt.Sprintf("sha256:%x", sha256.Sum256(raw))
}

// Change keeps a revoked grant distinct from an omitted role when leaving a lightweight node.
type Change struct {
	LightweightEdge          *bool   `json:"lightweight_edge"`
	AllowAppRuntime          *bool   `json:"allow_app_runtime"`
	AllowBuilds              *bool   `json:"allow_builds"`
	AllowSharedPool          *bool   `json:"allow_shared_pool"`
	AllowEdge                *bool   `json:"allow_edge"`
	AllowDNS                 *bool   `json:"allow_dns"`
	AllowInternalMaintenance *bool   `json:"allow_internal_maintenance"`
	DesiredControlPlaneRole  *string `json:"desired_control_plane_role"`
}

func (req Change) Empty() bool { return req == (Change{}) }

func (req Change) Apply(current model.MachinePolicy, runtimeObj *model.Runtime) (model.MachinePolicy, error) {
	next := current
	if req.AllowEdge != nil {
		next.AllowEdge = *req.AllowEdge
	}
	if req.AllowSharedPool != nil {
		next.AllowSharedPool = *req.AllowSharedPool
	}
	grantApp := req.AllowAppRuntime != nil && *req.AllowAppRuntime
	grantBuild := req.AllowBuilds != nil && *req.AllowBuilds
	grantShared := req.AllowSharedPool != nil && *req.AllowSharedPool
	lightweight := current.LightweightEdge && next.AllowEdge
	if req.LightweightEdge != nil {
		lightweight = *req.LightweightEdge
	} else if !current.AllowEdge && next.AllowEdge {
		lightweight = !grantApp && !grantBuild && !grantShared
	}
	if current.LightweightEdge && grantShared {
		return current, errors.New("leave lightweight Edge placement before joining the shared pool")
	}
	if lightweight {
		if !next.AllowEdge {
			return current, errors.New("lightweight_edge requires an enabled Edge")
		}
		if current.AllowSharedPool || next.AllowSharedPool || (runtimeObj != nil && model.RuntimeIsInternal(*runtimeObj)) {
			return current, errors.New("leave the shared pool before enabling lightweight Edge placement")
		}
		if grantApp || grantBuild {
			return current, errors.New("disable lightweight_edge before granting application or build placement")
		}
	}
	SetLightweightEdge(&next, lightweight)
	if req.AllowAppRuntime != nil {
		if lightweight {
			next.SuspendedAppRuntime = false
		} else {
			next.AllowAppRuntime = *req.AllowAppRuntime
		}
	}
	if req.AllowBuilds != nil {
		if lightweight {
			next.SuspendedBuilds = false
		} else {
			next.AllowBuilds = *req.AllowBuilds
		}
	}
	if req.AllowDNS != nil {
		next.AllowDNS = *req.AllowDNS
	}
	if req.AllowInternalMaintenance != nil {
		next.AllowInternalMaintenance = *req.AllowInternalMaintenance
	}
	if req.DesiredControlPlaneRole != nil {
		role := model.MachineControlPlaneRoleNone
		if trimmed := strings.TrimSpace(*req.DesiredControlPlaneRole); trimmed != "" {
			role = model.NormalizeMachineControlPlaneRole(trimmed)
			if role == "" {
				return current, errors.New("invalid desired control plane role")
			}
		}
		next.DesiredControlPlaneRole = role
	}
	return next, nil
}
