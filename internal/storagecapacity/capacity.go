// Package storagecapacity owns the meaning of persistent capacity. An empty
// reservation is a legacy/omitted value. "0" is an explicit, enforceable choice.
package storagecapacity

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"time"

	"fugue/internal/model"
)

const (
	ElasticClass = model.AppStorageClassElasticExt4
	FullClass    = model.AppStorageClassReservedLVM
	Project      = "project_blocks"
	Thick        = "thick_lv"
	FreshFor     = 30 * time.Second
	Action       = model.OperationTypeAppStorageCapacity
)

func ManagedClass(class string) bool {
	return class == ElasticClass || class == FullClass || NodeClass(class)
}

type Quantity = model.StorageQuantity

func Bytes(raw string) (int64, error) {
	n, err := model.ParseStorageBytes(raw)
	if err != nil {
		return 0, Invalid(err.Error())
	}
	return n, nil
}

func Canonical(n int64) Quantity { return model.CanonicalStorageQuantity(n) }

type Spec struct {
	Size        string   `json:"storage_size"`
	Reservation Quantity `json:"storage_reservation,omitempty"`
}
type Request struct {
	Adoption         *Adoption `json:"-"`
	Size             Quantity  `json:"storage_size,omitempty"`
	Reservation      Quantity  `json:"storage_reservation,omitempty"`
	Revision         *int64    `json:"expected_binding_revision,omitempty"`
	Digest           string    `json:"plan_digest,omitempty"`
	AllowDowntime    bool      `json:"allow_downtime,omitempty"`
	AllowReplacement bool      `json:"allow_replacement,omitempty"`
}
type Amount struct{ Limit, Reserved int64 }

func (a Amount) Spec() Spec { return Spec{string(Canonical(a.Limit)), Canonical(a.Reserved)} }
func (a Amount) Class() string {
	if a.Reserved == 0 {
		return ElasticClass
	}
	return FullClass
}
func (a Amount) Kind() string {
	if a.Reserved == 0 {
		return Project
	}
	return Thick
}

func Parse(s Spec) (Amount, error) {
	l, err := Bytes(s.Size)
	if err != nil || l <= 0 {
		return Amount{}, Invalid("storage_size must be a positive byte quantity")
	}
	r, err := Bytes(string(s.Reservation))
	if err != nil {
		return Amount{}, err
	}
	if r > l {
		return Amount{}, Invalid("storage_reservation exceeds storage_size")
	}
	if r != 0 && r != l {
		return Amount{}, Unsupported("partial reservation requires a backend with native per-volume guarantees")
	}
	if l%1024 != 0 {
		return Amount{}, Invalid("managed volume sizes must be multiples of 1 KiB")
	}
	return Amount{l, r}, nil
}
func Resolve(current Spec, change Request) (Amount, error) {
	if change.Size == "" && change.Reservation == "" {
		return Amount{}, Invalid("specify storage_size or storage_reservation")
	}
	old, err := Bytes(current.Size)
	if err != nil {
		return Amount{}, err
	}
	if change.Size != "" {
		next, err := Bytes(string(change.Size))
		if err != nil {
			return Amount{}, err
		}
		if next < old {
			return Amount{}, Reject("storage_shrink_unsupported", "persistent volumes cannot be shrunk", "keep the current limit or create a new volume")
		}
		if next > old && current.Reservation != "" && change.Reservation == "" {
			if n, _ := Bytes(string(current.Reservation)); n > 0 {
				return Amount{}, Invalid("explicitly approve the new full reservation when growing a reserved volume")
			}
		}
		current.Size = string(change.Size)
	}
	if change.Reservation != "" {
		current.Reservation = change.Reservation
	}
	if current.Reservation == "" {
		return Amount{}, Unsupported("legacy volume has no verified reservation contract")
	}
	return Parse(current)
}

// Commitment applies only inside one accounting domain. Never subtract a
// thick volume's unused protection from the parent VG's already-net free bytes.
func Commitment(used, reserved int64) (int64, int64) {
	return max(used, reserved), max(reserved-used, 0)
}

type Blocker struct {
	Code       string     `json:"code"`
	Reason     string     `json:"reason"`
	RetryOwner string     `json:"retry_owner"`
	NextAction string     `json:"next_action"`
	Retryable  bool       `json:"retryable"`
	ObservedAt *time.Time `json:"observed_at,omitempty"`
	Needed     *int64     `json:"needed_bytes,omitempty"`
	Available  *int64     `json:"available_bytes,omitempty"`
}

func (b *Blocker) Error() string { return b.Code + ": " + b.Reason }
func Reject(code, reason, next string) *Blocker {
	return &Blocker{Code: code, Reason: reason, RetryOwner: "caller", NextAction: next}
}
func Invalid(reason string) *Blocker {
	return Reject("invalid_storage_quantity", reason, "correct the requested quantities")
}
func Unsupported(reason string) *Blocker {
	return Reject("storage_reservation_unsupported", reason, "use a supported pool and request zero or the full limit")
}
func NeedsAction() *Blocker {
	return Reject("storage_capacity_action_required", "this change requires a reviewed capacity plan", "preview the storage capacity action")
}
func Stale(at time.Time) *Blocker {
	b := Reject("storage_evidence_stale", "fresh matching node evidence is required", "refresh the enrolled node observation before retrying")
	if !at.IsZero() {
		b.ObservedAt = &at
	}
	b.RetryOwner = "controller"
	b.Retryable = true
	return b
}
func Shortage(code string, need, free int64) *Blocker {
	b := Reject(code, "insufficient authorized or available capacity", "free capacity or request additional authorized capacity")
	b.Needed = &need
	free = max(0, free)
	b.Available = &free
	return b
}
func Digest(v any) string {
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(data))
}
