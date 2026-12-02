package contract

import "errors"

// ErrAutomationObservationExpired identifies a completed window whose first
// intent cannot be stored because its lifetime has already ended.
var ErrAutomationObservationExpired = errors.New("automation observation expired before its first commit")
