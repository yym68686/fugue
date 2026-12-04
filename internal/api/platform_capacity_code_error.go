package api

import (
	"errors"

	"fugue/internal/platformproducer/offlinerecovery/edgecode"
)

func codeObservationError(reason, detail string) *edgecode.Error {
	return &edgecode.Error{Reason: reason, Detail: detail}
}

func capacityCodeFailureResult(err error) capacityRecoveryResult {
	var code *edgecode.Error
	if errors.As(err, &code) {
		return capacityRecoveryResult{reason: code.Reason, codeDetail: code.Detail, codePlan: code.Plan}
	}
	// An unclassified transport, cancellation or decoding failure is unknown,
	// never proof that an old executable is running.
	return capacityRecoveryResult{reason: "code_observation_unavailable", codeDetail: "code_binding"}
}
