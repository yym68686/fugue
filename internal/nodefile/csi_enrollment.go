package nodefile

import (
	"context"
	"encoding/json"
	"io"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	csiEnrollmentVersion = "fugue-node-file-volume/v1"
	csiEnrollmentDataKey = "enrollment.json"
	maxCSIEnrollmentSize = 8 << 10
)

type ConfigMapGetter interface {
	Get(context.Context, string, metav1.GetOptions) (*corev1.ConfigMap, error)
}

// ExactCSIVolumeEnrollment reads one platform-owned, namespaced policy
// object. Wire the getter to the control namespace and grant only GET on
// the configured name. A workload cannot select its own policy object; an
// object recreated under the same name is not an authorized successor.
type ExactCSIVolumeEnrollment struct {
	Policies  ConfigMapGetter
	Namespace string
	Name      string
	UID       types.UID
}

type csiEnrollmentDocument struct {
	Schema string           `json:"schema"`
	Claim  string           `json:"claim"`
	Volume VolumeEnrollment `json:"volume"`
}

func (r ExactCSIVolumeEnrollment) CurrentNodeFileVolume(ctx context.Context, target Target, mount string) (VolumeEnrollment, string, error) {
	deny := func() (VolumeEnrollment, string, error) { return VolumeEnrollment{}, "", ErrUnauthorized }
	if ctx.Err() != nil || r.Policies == nil || r.UID == "" ||
		len(validation.IsDNS1123Label(r.Namespace)) != 0 || len(validation.IsDNS1123Subdomain(r.Name)) != 0 ||
		!validTarget(target) || !validGrantIdentifier(mount) {
		return deny()
	}
	ctx, cancel := context.WithTimeout(ctx, csiVolumeObservationBudget)
	defer cancel()
	policy, err := r.Policies.Get(ctx, r.Name, metav1.GetOptions{})
	if err != nil || ctx.Err() != nil || policy == nil || policy.Namespace != r.Namespace || policy.Name != r.Name ||
		policy.UID != r.UID || policy.ResourceVersion == "" || policy.DeletionTimestamp != nil ||
		len(policy.OwnerReferences) != 0 || len(policy.Data) != 1 || len(policy.BinaryData) != 0 {
		return deny()
	}
	raw := policy.Data[csiEnrollmentDataKey]
	if len(raw) == 0 || len(raw) > maxCSIEnrollmentSize {
		return deny()
	}
	d := json.NewDecoder(strings.NewReader(raw))
	d.DisallowUnknownFields()
	var document csiEnrollmentDocument
	if err := d.Decode(&document); err != nil || d.Decode(new(json.RawMessage)) != io.EOF {
		return deny()
	}
	// Canonical bytes make duplicate properties and ambiguous partial
	// changes invalid. The publisher writes one complete enrollment atom.
	canonical, err := json.Marshal(document)
	e := document.Volume
	if err != nil || string(canonical) != raw || document.Schema != csiEnrollmentVersion ||
		e.Target != target || e.MountID != mount || !cleanVolumePath(e.ContainerPath) ||
		!validGrantIdentifier(document.Claim) || !validGrantIdentifier(e.PodName) ||
		e.ClaimUID == "" || e.VolumeUID == "" || !validGrantIdentifier(e.VolumeName) ||
		!validGrantIdentifier(e.CSIDriver) || !validCSIVolumeHandle(e.VolumeHandle) {
		return deny()
	}
	return e, document.Claim, nil
}
