package contract

import (
	"errors"

	"fugue/internal/model"
)

var (
	ErrBillingBalanceDepleted = errors.New("billing balance depleted")
	ErrBillingResumeForbidden = errors.New("workload resume requires write access")
)

// BillingPauseTarget carries the resource identity and placement needed to
// process a billing hold, not the workload's desired configuration.
type BillingPauseTarget struct {
	model.BillingWorkloadPause
	TenantID  string
	ProjectID string
	RuntimeID string
}
