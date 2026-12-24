package observability

import (
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"strings"
	"syscall"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

const (
	kubernetesLogRetryLimit            = 5 * time.Minute
	kubernetesLogWarningRepeatInterval = time.Hour
	kubernetesLogRelapseWindow         = 15 * time.Minute
)

// A failed kubelet is shared by all of its container sources. Epochs prevent
// successful requests already in flight from closing a newly opened circuit.
// All fields are protected by cursorsMu, including the half-open probe lease.
type kubernetesLogNodeRetry struct {
	Failures             uint32
	NextAttempt          time.Time
	Probe                bool
	Epoch                uint64
	Visited              time.Time
	Trigger              logNodeBackoffObservation
	LastWarnedAt         time.Time
	LastWarnedClass      string
	LastWarnedStatus     int
	LastRecoveredAt      time.Time
	LastRecoveryLoggedAt time.Time
	RelapseCount         uint32
}

func (state kubernetesLogNodeRetry) blocksRead(now time.Time) bool {
	return state.Failures > 0 && (state.Probe || now.Before(state.NextAttempt))
}

type kubernetesLogNodeRead struct {
	Node  string
	Epoch uint64
	Probe bool
	// Populated only for a denied read, under the same lock as the decision.
	Backoff logNodeBackoffObservation
}

// The attempt that opened the active circuit epoch, not a read by the
// skipped source. Keep a fixed-size projection without URLs or log contents.
type logNodeBackoffObservation struct {
	Epoch            uint64                     `json:"epoch"`
	TriggeredAt      time.Time                  `json:"triggered_at"`
	SourceSHA256     string                     `json:"source_sha256"`
	Stage            string                     `json:"stage"`
	ErrorClass       string                     `json:"error_class"`
	ErrorHTTPStatus  int                        `json:"error_http_status,omitempty"`
	LastReadPhase    string                     `json:"last_read_phase,omitempty"`
	LastReadExchange logHTTPExchangeObservation `json:"last_read_http_exchange,omitzero"`
	HalfOpenProbe    bool                       `json:"half_open_probe_in_flight,omitempty"`
}

func (c *kubernetesLogCollector) logNow() time.Time {
	if c.clock != nil {
		return c.clock().UTC()
	}
	return time.Now().UTC()
}

func logRetryDelay(poll time.Duration, failures uint32) time.Duration {
	delay := min(kubernetesLogRetryLimit, max(15*time.Second, poll))
	for n := uint32(1); n < failures && delay < kubernetesLogRetryLimit; n++ {
		delay = min(kubernetesLogRetryLimit, delay*2)
	}
	// Downward jitter keeps the five-minute ceiling, even at saturation.
	return time.Duration(float64(delay) * (0.8 + rand.Float64()*0.2))
}

func logNodeUnavailable(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	// HTTP errors about a particular container (400/404), authorization (401/403)
	// and rate limiting (429) remain source-local. Gateway/internal failures and
	// transport errors cannot be fixed by opening another pod log on this node.
	if apierrors.IsServiceUnavailable(err) || apierrors.IsTimeout(err) || apierrors.IsServerTimeout(err) {
		return true
	}
	var status apierrors.APIStatus
	if errors.As(err, &status) {
		value := status.Status()
		if value.Code == 502 || value.Code == 504 {
			return true
		}
		if value.Code == 500 {
			message := strings.ToLower(err.Error() + " " + value.Message)
			if value.Details != nil {
				for _, cause := range value.Details.Causes {
					message += " " + strings.ToLower(cause.Message)
				}
			}
			for _, marker := range []string{"error dialing backend", "proxy error", "no agent available", "failed to find session", "dial tcp", "connection refused", "no route to host"} {
				if strings.Contains(message, marker) {
					return true
				}
			}
		}
	}
	message := strings.ToLower(err.Error())
	if strings.Contains(message, "http2: client connection lost") ||
		strings.Contains(message, "http2: server sent goaway") ||
		strings.Contains(message, "http2: response body closed") {
		return true
	}
	var network net.Error
	if errors.As(err, &network) {
		if _, isErrno := network.(syscall.Errno); !isErrno {
			return true
		}
	}
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

func (c *kubernetesLogCollector) beginLogNodeRead(node string, now time.Time) (kubernetesLogNodeRead, time.Time, bool) {
	ticket := kubernetesLogNodeRead{Node: node}
	if node == "" {
		return ticket, time.Time{}, true
	}
	c.cursorsMu.Lock()
	defer c.cursorsMu.Unlock()
	if c.nodeRetries == nil {
		c.nodeRetries = map[string]kubernetesLogNodeRetry{}
	}
	state := c.nodeRetries[node]
	state.Visited = now
	ticket.Epoch = state.Epoch
	allowed := !state.blocksRead(now)
	if state.Failures > 0 {
		if allowed {
			state.Probe, ticket.Probe = true, true
		} else if state.Trigger.Epoch == state.Epoch && state.Trigger.Epoch != 0 {
			ticket.Backoff = state.Trigger
			ticket.Backoff.HalfOpenProbe = state.Probe
		}
	}
	c.nodeRetries[node] = state
	return ticket, state.NextAttempt, allowed
}

// Returns whether this failure should emit a warning. Other requests from the
// same failed epoch still count as errors, but do not multiply warnings/backoff.
func (c *kubernetesLogCollector) finishLogNodeRead(ticket kubernetesLogNodeRead, err error, now time.Time, trigger func() logNodeBackoffObservation) bool {
	if ticket.Node == "" {
		return true
	}
	c.cursorsMu.Lock()
	defer c.cursorsMu.Unlock()
	state := c.nodeRetries[ticket.Node]
	if state.Epoch != ticket.Epoch {
		return false
	}
	emitWarning := true
	if logNodeUnavailable(err) {
		prevFailures := state.Failures
		if prevFailures == 0 && !state.LastRecoveredAt.IsZero() && now.Sub(state.LastRecoveredAt) <= kubernetesLogRelapseWindow {
			state.RelapseCount = min(state.RelapseCount+1, uint32(32))
		} else if prevFailures == 0 && !state.LastRecoveredAt.IsZero() && now.Sub(state.LastRecoveredAt) > kubernetesLogRelapseWindow {
			state.RelapseCount = 0
		}
		step := prevFailures + 1
		if prevFailures == 0 && state.RelapseCount > 0 {
			step = max(step, 1+state.RelapseCount)
		}
		state.Failures = min(step, uint32(32))
		state.Epoch++
		state.Probe = false
		state.NextAttempt = now.Add(logRetryDelay(c.pipeline.cfg.KubernetesLogPollInterval, state.Failures))
		state.Trigger = logNodeBackoffObservation{}
		if trigger != nil {
			state.Trigger = trigger()
			state.Trigger.Epoch, state.Trigger.TriggeredAt = state.Epoch, now
		}
		errClass := state.Trigger.ErrorClass
		if errClass == "" {
			errClass = logReadErrorClass(err)
		}
		httpStatus := state.Trigger.ErrorHTTPStatus
		if httpStatus == 0 {
			httpStatus = logReadHTTPStatus(err)
		}
		if prevFailures > 0 || state.RelapseCount > 0 {
			sameSignature := errClass == state.LastWarnedClass && httpStatus == state.LastWarnedStatus
			if sameSignature && !state.LastWarnedAt.IsZero() && now.Sub(state.LastWarnedAt) < kubernetesLogWarningRepeatInterval {
				emitWarning = false
			}
		}
		if emitWarning {
			state.LastWarnedAt = now
			state.LastWarnedClass = errClass
			state.LastWarnedStatus = httpStatus
		}
	} else if ticket.Probe {
		state.Probe = false
		if !errors.Is(err, context.Canceled) {
			state.Failures, state.NextAttempt = 0, time.Time{}
			state.Epoch++
			state.Trigger = logNodeBackoffObservation{}
			state.LastRecoveredAt = now
			if state.RelapseCount == 0 || state.LastRecoveryLoggedAt.IsZero() || now.Sub(state.LastRecoveryLoggedAt) >= kubernetesLogWarningRepeatInterval {
				state.LastRecoveryLoggedAt = now
				c.pipeline.logger.Printf("Kubernetes log node reachable again node=%s; resuming retained cursors", ticket.Node)
			}
		}
	}
	state.Visited = now
	c.nodeRetries[ticket.Node] = state
	return emitWarning
}

func (c *kubernetesLogCollector) deferLogSource(cur *kubernetesLogCursor) {
	cur.Failures = min(cur.Failures+1, uint32(32))
	cur.NextAttempt = c.logNow().Add(logRetryDelay(c.pipeline.cfg.KubernetesLogPollInterval, cur.Failures))
}
