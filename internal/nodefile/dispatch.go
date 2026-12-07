package nodefile

import (
	"bytes"
	"context"
	"errors"
)

var (
	ErrGrantAlreadyClaimed = errors.New("node file mutation grant already claimed; inspect the target")
	ErrOutcomeUnknown      = errors.New("node file mutation outcome unknown; inspect the target")
)

// MutationClaims must durably reserve a verified grant once across every
// executor that can accept it. A timeout is not evidence of non-reservation.
// The reservation must not be released on invocation failure or cancellation,
// and must survive process restarts until the grant cannot be admitted again.
type MutationClaims interface {
	ClaimMutation(context.Context, Binding) (first bool, err error)
}

// Executor implements only the operation in the binding; it must resolve the
// mount against the exact container incarnation when opening it, must confine
// every path component, and must never reinterpret the binding as a command.
type Executor interface {
	ExecuteFile(context.Context, Binding, []byte) ([]byte, error)
}

// Dispatcher is a transport-independent admission boundary. Revocation and
// incarnation are checked again after claiming a mutation, because a claim
// round trip is not evidence that the earlier authorization is still valid.
type Dispatcher struct {
	Authorizer Authorizer
	Claims     MutationClaims
	Executor   Executor
}

func (d Dispatcher) Execute(ctx context.Context, credential []byte, request Request) ([]byte, error) {
	return d.ExecutePayload(ctx, credential, request, nil)
}

func (d Dispatcher) ExecutePayload(ctx context.Context, credential []byte, request Request, data []byte) ([]byte, error) {
	if d.Executor == nil {
		return nil, ErrUnauthorized
	}
	if request.Operation == Write {
		if data == nil || len(data) > MaxWriteBytes {
			return nil, ErrUnauthorized
		}
		// Transfer ownership of the bytes before verifying them. The exact
		// buffer verified here is what reaches the typed executor.
		data = bytes.Clone(data)
		spec := request.Options.Write
		if ValidateWrite(spec, data, spec.Mode, spec.MkdirParents) != nil {
			return nil, ErrUnauthorized
		}
	} else if data != nil {
		return nil, ErrUnauthorized
	}
	bound, err := d.Authorizer.Authorize(ctx, credential, request)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithDeadline(ctx, bound.ExpiresAt)
	defer cancel()
	if ctx.Err() != nil {
		return nil, ErrUnauthorized
	}
	switch bound.Request.Operation {
	case List, Read:
		return d.Executor.ExecuteFile(ctx, bound, nil)
	case Write, Mkdir, Remove:
		if d.Claims == nil {
			return nil, ErrUnauthorized
		}
		first, err := d.Claims.ClaimMutation(ctx, bound)
		if err != nil {
			return nil, ErrUnauthorized
		}
		if !first {
			return nil, ErrGrantAlreadyClaimed
		}
	default:
		return nil, ErrUnauthorized
	}
	current, err := d.Authorizer.Authorize(ctx, credential, request)
	if err != nil || !sameBinding(current, bound) || ctx.Err() != nil {
		return nil, ErrUnauthorized
	}
	result, err := d.Executor.ExecuteFile(ctx, bound, data)
	if err != nil || ctx.Err() != nil {
		// Once invoked, neither partial output nor a lost receipt proves that
		// replay is safe. The grant stays claimed regardless of this result.
		return nil, ErrOutcomeUnknown
	}
	return result, nil
}

func sameBinding(a, b Binding) bool {
	return a.Target == b.Target && a.MountID == b.MountID && a.MountPath == b.MountPath && a.PodName == b.PodName && a.Request == b.Request &&
		a.GrantID == b.GrantID && a.IssuedAt.Equal(b.IssuedAt) && a.ExpiresAt.Equal(b.ExpiresAt)
}
