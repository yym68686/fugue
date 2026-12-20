package backuprestore

import (
	"context"
	"errors"
	"regexp"
	"strconv"
	"time"

	"fugue/internal/model"
)

type Cluster interface {
	GetJSON(context.Context, string, any) error
	CreateJSON(context.Context, string, any, any) error
	DeleteJSON(context.Context, string, any) error
	IsNotFound(error) bool
}

type Environment struct {
	Cluster           Cluster
	Namespace         string
	NamespaceUID      string
	Image             string
	LonghornNamespace string
}

var namespaceName = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)
var pinnedImage = regexp.MustCompile(`^[a-zA-Z0-9./:_-]+@sha256:[a-f0-9]{64}$`)

func (e Environment) Valid() bool {
	return e.Cluster != nil && namespaceName.MatchString(e.Namespace) && e.NamespaceUID != "" &&
		e.Namespace != "default" && e.Namespace != e.LonghornNamespace && namespaceName.MatchString(e.LonghornNamespace) &&
		pinnedImage.MatchString(e.Image)
}

// Private state is never part of a tenant response.
type Receipt struct {
	Proof       Proof
	Environment string
	UIDs        map[string]string
}

type Claim struct {
	Run      model.BackupRestoreRun
	Token    string
	Artifact model.BackupArtifact
	Plan     model.BackupRestorePlan
	Receipt  Receipt
}

type Reader func(context.Context, model.BackupArtifact) ([]byte, error)
type Guard func(context.Context) error

var ErrIsolation = errors.New("isolation proof unavailable")
var ErrOwnership = errors.New("isolated recovery object identity mismatch")
var ErrPending = errors.New("isolated recovery in progress")
var ErrVerification = errors.New("isolated recovery verification failed")

// Step makes at most one external mutation. The next observation re-reads
// the same name. Network failures keep the capacity and artifact pinned.
func (e Environment) Step(ctx context.Context, c *Claim, read Reader, guard Guard, now time.Time) error {
	if !e.Valid() || c.Run.ExecutionVersion != Version || c.Run.Mode != model.BackupRestoreModeClone ||
		c.Run.ID == "" || c.Run.ArtifactID != c.Artifact.ID || c.Plan.ID != c.Run.PlanID ||
		c.Plan.PlanDigest == "" || c.Plan.PlanDigest != PlanDigest(c.Plan, c.Artifact) {
		return ErrOwnership
	}
	identity := digest(e.NamespaceUID, e.LonghornNamespace, e.Image)
	if c.Receipt.Environment != "" && c.Receipt.Environment != identity {
		return ErrOwnership
	}
	if c.Receipt.UIDs == nil {
		c.Receipt.UIDs = map[string]string{}
	}
	if c.Run.StartedAt != nil && now.Sub(*c.Run.StartedAt) > time.Hour && c.Run.Stage != "cleanup" {
		c.fail("restore_timeout", now)
	}
	if c.Run.Stage == "cleanup" && c.Receipt.Environment == "" {
		c.done(now)
		return nil
	}
	if err := e.isolated(ctx); err != nil {
		return err
	}
	c.Receipt.Environment = identity
	if c.Run.Stage == "verify_remote" {
		raw, err := read(ctx, c.Artifact)
		if err != nil {
			return ErrVerification
		}
		proof, err := ExpectedProof(raw, c.Artifact.LogicalBytes)
		if err != nil {
			return ErrVerification
		}
		c.Receipt.Proof = proof
		c.advance("restore_volume", now)
		return nil
	}
	objects := e.objects(c)
	switch c.Run.Stage {
	case "restore_volume":
		vol, err := e.ensure(ctx, c, objects[0], guard)
		if err != nil {
			return err
		}
		state := nested(vol, "status")
		if state["robustness"] == "faulted" || state["restoreStatus"] == "failed" {
			return ErrVerification
		}
		if state["state"] != "detached" || state["restoreRequired"] != false {
			return ErrPending
		}
		c.advance("verify_blocks", now)
	case "verify_blocks":
		for i, obj := range objects {
			got, err := e.ensure(ctx, c, obj, guard)
			if err != nil {
				return err
			}
			if i == 2 && nested(got, "status")["phase"] != "Bound" {
				return ErrPending
			}
			if i == 3 {
				conditions, _ := nested(got, "status")["conditions"].([]any)
				complete := false
				for _, v := range conditions {
					condition, _ := v.(map[string]any)
					if condition["status"] != "True" {
						continue
					}
					if condition["type"] == "Failed" {
						return ErrVerification
					}
					if condition["type"] == "Complete" {
						complete = true
					}
				}
				if !complete {
					return ErrPending
				}
			}
		}
		c.Run.VerifiedAt = &now
		c.Run.Verification = "remote_block_map_verified"
		c.advance("cleanup", now)
	case "cleanup":
		for i := len(objects) - 1; i >= 0; i-- {
			obj := objects[i]
			current, err := e.get(ctx, c, obj)
			if e.Cluster.IsNotFound(err) {
				continue
			}
			if err != nil {
				return err
			}
			meta := nested(current, "metadata")
			if meta["deletionTimestamp"] != nil {
				return ErrPending
			}
			if i == 0 && nested(current, "status")["state"] != "detached" {
				return ErrPending
			}
			if err := guard(ctx); err != nil {
				return err
			}
			body := object{"apiVersion": "v1", "kind": "DeleteOptions", "propagationPolicy": "Foreground",
				"preconditions": object{"uid": meta["uid"], "resourceVersion": meta["resourceVersion"]}}
			if err := e.Cluster.DeleteJSON(ctx, obj.path(), body); err != nil {
				return err
			}
			return ErrPending
		}
		c.done(now)
	default:
		return ErrOwnership
	}
	return nil
}

func (c *Claim) Fail(code string, now time.Time) {
	if c.Run.Stage != "cleanup" {
		c.fail(code, now)
	}
}
func (c *Claim) fail(code string, now time.Time) {
	c.Run.ErrorCode = code
	c.Run.ErrorMessage = "The isolated copy could not be verified. The service volume was not changed."
	c.advance("cleanup", now)
}
func (c *Claim) done(now time.Time) {
	c.Run.Status = model.BackupRestoreStatusSucceeded
	if c.Run.VerifiedAt == nil || c.Run.ErrorCode != "" {
		c.Run.Status = model.BackupRestoreStatusFailed
	}
	c.Run.FinishedAt = &now
	c.advance("finished", now)
}
func (c *Claim) advance(next string, now time.Time) {
	for i := range c.Run.Phases {
		phase := &c.Run.Phases[i]
		if phase.Name == c.Run.Stage {
			phase.CompletedAt = &now
			phase.Status = "succeeded"
			if c.Run.ErrorCode != "" && c.Run.Stage != "cleanup" {
				phase.Status = "failed"
			}
		}
		if phase.Name == next {
			phase.StartedAt = &now
			phase.Status = "running"
		}
	}
	c.Run.Stage = next
}

type object = map[string]any
type resource struct {
	collection, name string
	body             object
}

func (r resource) path() string        { return r.collection + "/" + r.name }
func nested(o object, k string) object { m, _ := o[k].(object); return m }
func number(n int64) string            { return strconv.FormatInt(n, 10) }
