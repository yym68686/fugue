package storagecapacity

import (
	"strings"
	"time"

	"fugue/internal/model"
)

func IndependentWriter(spec model.AppSpec) bool {
	ps := spec.PersistentStorage
	if ps == nil {
		return false
	}
	_, err := model.NormalizeAppPersistentStorageMode(ps.Mode)
	return err == nil && len(ps.Mounts) > 0 && spec.Workspace == nil && spec.Failover == nil && !model.AppSpecVolumeReplicationEnabled(spec) &&
		(spec.NodeLoss == nil || spec.NodeLoss.Mode == model.AppNodeLossWait) && !model.AppZeroDowntimeEnabled(spec) && spec.Replicas <= 1 && ps.WriterPolicy != model.AppStorageWriterPolicyAllowOverlap
}

// A decision applies to a new independent claim. Existing generations are
// always read from the binding, including after a runtime policy change.
type Selection struct {
	Amount       Amount
	Mode, Source string
	Shadow, Skip bool
}

// A shared directory opens the default path only when it can accept the
// normal omitted-size request. Other profiles retain their minimum probe.
func (p NodePool) CheckNewOrder(policy RuntimePolicy, minimum int64, now time.Time) error {
	a := Amount{Limit: minimum}
	if p.Device.Root != nil && p.Device.Root.Sharing != nil {
		var err error
		a, err = Parse(Spec{Size: model.DefaultManagedWorkspaceStorageSize, Reservation: "0"})
		if err != nil {
			return err
		}
	}
	_, err := p.Admit(policy, a, min(a.Limit, policy.Startup), now)
	return err
}

func (p RuntimePolicy) ResolveNew(tenant string, spec model.AppSpec, actor string) (Selection, error) {
	var choice Selection
	ps := spec.PersistentStorage
	if ps == nil {
		return choice, nil
	}
	class := strings.TrimSpace(ps.StorageClassName)
	if ps.CapacityScope != "" || class == AccountClass {
		return choice, AccountScoped()
	}
	if p.Contract == AccountContract {
		if NodeClass(class) {
			return choice, AccountUnavailable("this runtime does not issue individual node grants")
		}
		return choice, nil
	}
	pinned := class != "" && !ps.DefaultedClass
	if pinned && !NodeClass(class) {
		return choice, nil
	}
	explicit := ps.StorageReservation != "" || NodeClass(class)
	choice.Shadow = p.Stage == "observe" && p.Eligible(tenant)
	if !choice.Shadow && !p.Select(tenant, explicit) {
		if NodeClass(class) {
			return choice, Unsupported("runtime policy does not admit this node storage request")
		}
		return choice, nil
	}
	mode, _ := model.NormalizeAppPersistentStorageMode(ps.Mode)
	if !IndependentWriter(spec) || spec.Postgres != nil || ps.ClaimName != "" || ps.SharedSubPath != "" || ps.StoragePath != "" {
		if explicit {
			return choice, Unsupported("node storage needs an independent mounted single-writer volume without replication")
		}
		choice.Skip = true
		return choice, nil
	}
	desired := Spec{Size: ps.StorageSize, Reservation: ps.StorageReservation}
	if desired.Size == "" {
		desired.Size = model.DefaultManagedWorkspaceStorageSize
	}
	if desired.Reservation == "" {
		desired.Reservation = "0"
		if class == NodeFullClass {
			desired.Reservation = Quantity(desired.Size)
		}
	}
	a, err := Parse(desired)
	if err != nil {
		return choice, err
	}
	if pinned && class != a.NodeClass() {
		return choice, Reject("storage_class_incompatible", "class conflicts with the approved reservation", "omit the class or match the selected reservation")
	}
	if actor == model.ActorTypeWorkload && a.Reserved != 0 {
		return choice, Reject("storage_reservation_forbidden", "child workloads cannot reserve dedicated devices", "use the tenant resource administrator")
	}
	if err = p.AllowNew(a); err != nil {
		return choice, err
	}

	choice.Mode, choice.Amount, choice.Source = mode, a, "runtime_default"
	if explicit {
		choice.Source = "explicit"
	}
	return choice, nil
}
