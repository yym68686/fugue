package nodefile

import (
	"context"
	"errors"
	"fugue/internal/testkit"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type dispatchAuthority struct {
	binding Binding
	revoked atomic.Bool
}

func (a *dispatchAuthority) Verify(context.Context, []byte) (Binding, error) {
	if a.revoked.Load() {
		return Binding{}, ErrUnauthorized
	}
	return a.binding, nil
}

func (a *dispatchAuthority) Lookup(context.Context, Target, string) (Target, error) {
	return a.binding.Target, nil
}

type claimFunc func(context.Context, Binding) (bool, error)

func (f claimFunc) ClaimMutation(ctx context.Context, b Binding) (bool, error) { return f(ctx, b) }

type executeFunc func(context.Context, Binding) ([]byte, error)
type payloadExecutor func(context.Context, Binding, []byte) ([]byte, error)

func (f executeFunc) ExecuteFile(ctx context.Context, b Binding, _ []byte) ([]byte, error) {
	return f(ctx, b)
}

func (f payloadExecutor) ExecuteFile(ctx context.Context, b Binding, data []byte) ([]byte, error) {
	return f(ctx, b, data)
}

func dispatchFixture(op Operation) (*dispatchAuthority, Request, Dispatcher) {
	now := time.Now()
	request := Request{Operation: op, Path: "dir/item"}
	a := &dispatchAuthority{binding: Binding{
		Target:  Target{TenantID: "tenant", AppID: "app", Node: "node", Namespace: "namespace", PodUID: "pod-uid", ContainerID: "container-id", ContainerName: "app"},
		MountID: "workspace", Request: request, GrantID: "grant", IssuedAt: now, ExpiresAt: now.Add(MaxGrantLifetime),
	}}
	return a, request, Dispatcher{Authorizer: Authorizer{Node: "node", Authority: a}}
}

func TestDispatchNeverReplaysMutationAfterLostResponse(t *testing.T) {
	_, request, d := dispatchFixture(Remove)
	var claimed atomic.Bool
	var executions atomic.Int32
	d.Claims = claimFunc(func(_ context.Context, b Binding) (bool, error) {
		testkit.Check(t, b.GrantID == "grant", "claim was not bound to the verified grant")
		return claimed.CompareAndSwap(false, true), nil
	})
	d.Executor = executeFunc(func(_ context.Context, b Binding) ([]byte, error) {
		executions.Add(1)
		return []byte("untrusted partial response"), io.ErrUnexpectedEOF
	})

	var wg sync.WaitGroup
	var unknown, duplicate atomic.Int32
	for range 20 {
		wg.Go(func() {
			out, err := d.Execute(t.Context(), []byte("fixture credential"), request)
			switch {
			case out != nil:
				t.Error("partial mutation result was delivered")
			case errors.Is(err, ErrOutcomeUnknown):
				unknown.Add(1)
			case errors.Is(err, ErrGrantAlreadyClaimed):
				duplicate.Add(1)
			default:
				t.Errorf("unexpected mutation result: %v", err)
			}
		})
	}
	wg.Wait()
	testkit.Require(t, !(executions.Load() != 1 || unknown.Load() != 1 || duplicate.Load() != 19), "one grant did not have exactly one dispatch")
}

func TestDispatchFailsClosedAfterRevocationOrClaimFailure(t *testing.T) {
	for _, scenario := range []string{"revoked", "claim unavailable", "claim missing"} {
		t.Run(scenario, func(t *testing.T) {
			a, request, d := dispatchFixture(Mkdir)
			switch scenario {
			case "revoked":
				d.Claims = claimFunc(func(context.Context, Binding) (bool, error) {
					a.revoked.Store(true)
					return true, nil
				})
			case "claim unavailable":
				d.Claims = claimFunc(func(context.Context, Binding) (bool, error) {
					return false, context.DeadlineExceeded
				})
			}
			d.Executor = executeFunc(func(context.Context, Binding) ([]byte, error) {
				t.Fatal("operation invoked after authority could not be proven")
				return nil, nil
			})
			if _, err := d.Execute(t.Context(), []byte("fixture credential"), request); !errors.Is(err, ErrUnauthorized) {
				t.Fatalf("mutation was not rejected: %v", err)
			}
		})
	}
}

func TestDispatchReadDoesNotRequireMutationClaim(t *testing.T) {
	a, request, d := dispatchFixture(Read)
	d.Executor = executeFunc(func(ctx context.Context, b Binding) ([]byte, error) {
		deadline, ok := ctx.Deadline()
		testkit.Require(t, !(!ok || deadline.After(b.ExpiresAt) || !sameBinding(b, a.binding)), "executor did not receive the exact, expiring grant")
		return []byte("read result"), nil
	})
	got, err := d.Execute(t.Context(), []byte("fixture credential"), request)
	testkit.Requiref(t, !(err != nil || string(got) != "read result"), "unexpected read outcome: %q, %v", got, err)
}

func TestDispatchBindsExactWritePayloadBeforeClaim(t *testing.T) {
	a, request, d := dispatchFixture(Write)
	data := []byte("confirmed bytes")
	expected, err := DescribeWrite(data, 0640, true)
	testkit.NoErr(t, err)
	request.Options.Write = expected
	a.binding.Request = request
	var claims int
	d.Claims = claimFunc(func(context.Context, Binding) (bool, error) {
		claims++
		return true, nil
	})
	d.Executor = payloadExecutor(func(_ context.Context, bound Binding, supplied []byte) ([]byte, error) {
		testkit.Require(t, !(!sameBinding(bound, a.binding) || string(supplied) != "confirmed bytes"), "executor received changed bytes or options")
		supplied[0] = 'x'
		return nil, nil
	})
	modeChanged, parentChanged := request, request
	modeChanged.Options.Write.Mode = 0777
	parentChanged.Options.Write.MkdirParents = false
	for _, candidate := range []struct {
		request Request
		data    []byte
	}{
		{request, []byte("modified bytes")},
		{request, nil},
		{modeChanged, data},
		{parentChanged, data},
	} {
		if _, err := d.ExecutePayload(t.Context(), []byte("fixture credential"), candidate.request, candidate.data); !errors.Is(err, ErrUnauthorized) {
			t.Fatalf("changed write was not denied: %v", err)
		}
	}
	testkit.Requiref(t, claims == 0, "invalid write burned a valid claim: %d", claims)
	if _, err := d.ExecutePayload(t.Context(), []byte("fixture credential"), request, data); err != nil || string(data) != "confirmed bytes" || claims != 1 {
		t.Fatalf("valid write or buffer ownership failed: claims=%d payload=%q err=%v", claims, data, err)
	}
}

func TestDispatchDoesNotElevateFileMutationOptions(t *testing.T) {
	for _, test := range []struct {
		operation Operation
		options   Options
	}{
		{Remove, Options{Recursive: true}},
		{Mkdir, Options{Parents: true}},
		{Mkdir, Options{Mode: 0777}},
	} {
		_, request, d := dispatchFixture(test.operation)
		request.Options = test.options
		d.Claims = claimFunc(func(context.Context, Binding) (bool, error) {
			t.Fatal("changed mutation option reached the claim")
			return false, nil
		})
		d.Executor = executeFunc(func(context.Context, Binding) ([]byte, error) {
			t.Fatal("changed mutation option reached the executor")
			return nil, nil
		})
		if _, err := d.Execute(t.Context(), []byte("fixture credential"), request); !errors.Is(err, ErrUnauthorized) {
			t.Fatalf("changed mutation option was accepted: %+v %v", request, err)
		}
	}
}
