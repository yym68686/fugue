// Package nodefile defines the authorization boundary for the typed node file
// data path. It is intentionally separate from managed SSH or generic exec.
package nodefile

import (
	"context"
	"errors"
	"io/fs"
	"path"
	"strings"
	"time"
)

var ErrUnauthorized = errors.New("node file access is not authorized")

const (
	MaxGrantLifetime = 30 * time.Second
	MaxPathBytes     = 4096
)

type Operation string

const (
	List   Operation = "list"
	Read   Operation = "read"
	Write  Operation = "write"
	Mkdir  Operation = "mkdir"
	Remove Operation = "remove"
)

// Target is a single live container incarnation. String equality is
// intentional: an identifier is never normalized into another identity.
type Target struct {
	TenantID      string
	AppID         string
	Node          string
	Namespace     string
	PodUID        string
	ContainerID   string
	ContainerName string
}

type Request struct {
	Operation Operation
	// Path is relative to the authorized mount, not a host path. Only listing
	// may address the mount itself ("."). The exact operation and path are
	// authorized, rather than accepting a reusable ambient filesystem grant.
	Path    string
	Options Options
}

// Options are part of the exact authorized request. Unused fields must be
// zero so different transports cannot interpret the same grant differently.
type Options struct {
	Depth        int
	ReadMaxBytes int
	Write        WritePayload
	Mode         uint32
	Parents      bool
	Recursive    bool
}

type Binding struct {
	Target    Target
	MountID   string
	MountPath string `json:"MountPath,omitempty"`
	PodName   string `json:"PodName,omitempty"`
	Request   Request
	GrantID   string
	IssuedAt  time.Time
	ExpiresAt time.Time
}

// Verify must authenticate the grant for this service and consult current
// revocation state. Lookup must resolve the actual incarnation from the node
// runtime and authorize the named mount for the target. Neither operation may
// fall back to stale information when its authority is unavailable.
type Authority interface {
	Verify(context.Context, []byte) (Binding, error)
	Lookup(context.Context, Target, string) (Target, error)
}

type Authorizer struct {
	Node            string
	Authority       Authority
	ReservedTopDirs []string
	clock           func() time.Time
}

func (a Authorizer) Authorize(ctx context.Context, credential []byte, req Request) (Binding, error) {
	deny := func() (Binding, error) { return Binding{}, ErrUnauthorized }
	if ctx.Err() != nil || a.Authority == nil || a.Node == "" || len(credential) == 0 || len(credential) > 8192 || !validRequest(req, a.ReservedTopDirs) {
		return deny()
	}
	clock := a.clock
	if clock == nil {
		clock = time.Now
	}
	grant, err := a.Authority.Verify(ctx, credential)
	now := clock()
	if err != nil || ctx.Err() != nil || grant.GrantID == "" || grant.MountID == "" || grant.Request != req ||
		!validTarget(grant.Target) || grant.Target.Node != a.Node || grant.IssuedAt.IsZero() || grant.IssuedAt.After(now) ||
		!grant.ExpiresAt.After(now) || grant.ExpiresAt.Sub(grant.IssuedAt) > MaxGrantLifetime {
		return deny()
	}
	lookupCtx, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
	defer cancel()
	live, err := a.Authority.Lookup(lookupCtx, grant.Target, grant.MountID)
	if err != nil || lookupCtx.Err() != nil || live != grant.Target || !grant.ExpiresAt.After(clock()) {
		return deny()
	}
	return grant, nil
}

func validTarget(t Target) bool {
	return t.TenantID != "" && t.AppID != "" && t.Node != "" && t.Namespace != "" &&
		t.PodUID != "" && t.ContainerID != "" && t.ContainerName != ""
}

func validRequest(r Request, reserved []string) bool {
	options := r.Options
	switch r.Operation {
	case List:
		if options != (Options{Depth: options.Depth}) || options.Depth < 0 || options.Depth > 20 {
			return false
		}
	case Read:
		if options != (Options{ReadMaxBytes: options.ReadMaxBytes}) || options.ReadMaxBytes < 0 || options.ReadMaxBytes > MaxWriteBytes {
			return false
		}
	case Write:
		if options != (Options{Write: options.Write}) || !validWriteDescription(options.Write) {
			return false
		}
	case Mkdir:
		if options != (Options{Mode: options.Mode, Parents: options.Parents}) || options.Mode&^uint32(0777) != 0 {
			return false
		}
	case Remove:
		if options != (Options{Recursive: options.Recursive}) {
			return false
		}
	default:
		return false
	}
	if len(r.Path) > MaxPathBytes || !fs.ValidPath(r.Path) || strings.ContainsAny(r.Path, "\\\x00") || path.Clean(r.Path) != r.Path || r.Path == "." && r.Operation != List {
		return false
	}
	first, _, _ := strings.Cut(r.Path, "/")
	for _, blocked := range reserved {
		if first == blocked {
			return false
		}
	}
	return true
}
