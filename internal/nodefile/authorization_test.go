package nodefile

import (
	"context"
	"errors"
	"fugue/internal/testkit"
	"strings"
	"testing"
	"time"
)

type fixtureAuthority struct {
	grant                  Binding
	live                   Target
	authError, lookupError error
	lookups                int
	lookup                 func()
}

func (f *fixtureAuthority) Verify(context.Context, []byte) (Binding, error) {
	return f.grant, f.authError
}

func (f *fixtureAuthority) Lookup(context.Context, Target, string) (Target, error) {
	f.lookups++
	if f.lookup != nil {
		f.lookup()
	}
	return f.live, f.lookupError
}

func TestAuthorizeExactLiveContainerAndMount(t *testing.T) {
	for _, scenario := range []struct {
		name    string
		change  func(*fixtureAuthority, *Request, *time.Time)
		want    bool
		lookups int
	}{
		{"same incarnation", func(*fixtureAuthority, *Request, *time.Time) {}, true, 1},
		{"grant revoked", func(f *fixtureAuthority, _ *Request, _ *time.Time) { f.authError = errors.New("revoked") }, false, 0},
		{"authority lookup unavailable", func(f *fixtureAuthority, _ *Request, _ *time.Time) { f.lookupError = context.DeadlineExceeded }, false, 1},
		{"different pod", func(f *fixtureAuthority, _ *Request, _ *time.Time) { f.live.PodUID += "-new" }, false, 1},
		{"different process in same pod", func(f *fixtureAuthority, _ *Request, _ *time.Time) { f.live.ContainerID += "-new" }, false, 1},
		{"different tenant", func(f *fixtureAuthority, _ *Request, _ *time.Time) { f.live.TenantID += "-other" }, false, 1},
		{"grant issued for different node", func(f *fixtureAuthority, _ *Request, _ *time.Time) { f.grant.Target.Node += "-other" }, false, 0},
		{"grant for read cannot delete", func(_ *fixtureAuthority, r *Request, _ *time.Time) { r.Operation = Remove }, false, 0},
		{"grant for different path", func(_ *fixtureAuthority, r *Request, _ *time.Time) { r.Path = "another/file" }, false, 0},
		{"grant lifetime too long", func(f *fixtureAuthority, _ *Request, _ *time.Time) {
			f.grant.ExpiresAt = f.grant.IssuedAt.Add(time.Minute)
		}, false, 0},
		{"expires during lookup", func(f *fixtureAuthority, _ *Request, now *time.Time) { f.lookup = func() { *now = f.grant.ExpiresAt } }, false, 1},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			now := time.Now()
			target := Target{TenantID: "tenant", AppID: "app", Node: "node", Namespace: "namespace", PodUID: "pod-uid", ContainerID: "container-id", ContainerName: "app"}
			request := Request{Operation: Read, Path: "dir/file"}
			f := &fixtureAuthority{grant: Binding{Target: target, MountID: "workspace", Request: request, GrantID: "grant-id", IssuedAt: now, ExpiresAt: now.Add(10 * time.Second)}, live: target}
			a := Authorizer{Node: "node", Authority: f, ReservedTopDirs: []string{".fugue"}, clock: func() time.Time { return now }}
			scenario.change(f, &request, &now)
			bound, err := a.Authorize(t.Context(), []byte("synthetic credential"), request)
			testkit.Requiref(t, !(f.lookups != scenario.lookups || (err == nil) != scenario.want || scenario.want && bound != f.grant || !scenario.want && (!errors.Is(err, ErrUnauthorized) || bound != (Binding{}))), "authorization differs from expected outcome, lookups=%d error=%v", f.lookups, err)
		})
	}
}

func TestRejectUnknownOpcodesAndInvalidPaths(t *testing.T) {
	for _, request := range []Request{
		{Operation: Read}, {Operation: Read, Path: "/absolute"}, {Operation: Read, Path: ".fugue/settings"},
		{Operation: Read, Path: "file/../other"}, {Operation: Read, Path: "file/./other"}, {Operation: Read, Path: "dir//file"},
		{Operation: Read, Path: "file\x00suffix"}, {Operation: Read, Path: `dir\file`},
		{Operation: Read, Path: strings.Repeat("x", MaxPathBytes+1)}, {Operation: Remove, Path: "."},
		{Operation: Operation("shell"), Path: "valid/file"},
	} {
		testkit.Checkf(t, !validRequest(request, []string{".fugue"}), "accepted unsafe file request %#v", request)
	}
	testkit.Require(t, !(!validRequest(Request{Operation: List, Path: "."}, []string{".fugue"}) ||
		!validRequest(Request{Operation: Read, Path: "dir/文件"}, []string{".fugue"})), "rejected a valid scoped read")
}
