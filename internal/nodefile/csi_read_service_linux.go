//go:build linux

package nodefile

import (
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"net/http"

	"k8s.io/apimachinery/pkg/util/validation"
)

// CSIReadService wires the transport only to an enrolled CSI read resolver.
// It has no mutation executor or grant-claim store, including in failed or
// partially configured deployments.
type CSIReadService struct {
	Node, Identity, ClientIdentity string
	SigningKeyID                   string
	SigningKey                     ed25519.PublicKey
	Enrollment                     ExactCSIVolumeEnrollment
	Resolver                       CSIReadMountResolver
	ReservedTopDirs                []string
	Parallel                       int
}

func (s CSIReadService) HTTPServer(tlsConfig *tls.Config) (*http.Server, error) {
	if len(validation.IsDNS1123Subdomain(s.Node)) != 0 ||
		len(validation.IsDNS1123Subdomain(s.Identity)) != 0 ||
		len(validation.IsDNS1123Subdomain(s.ClientIdentity)) != 0 || s.Identity == s.ClientIdentity ||
		!validGrantIdentifier(s.SigningKeyID) || len(s.SigningKey) != ed25519.PublicKeySize ||
		s.Enrollment.Policies == nil || s.Enrollment.UID == "" || s.Resolver.Node != s.Node ||
		len(validation.IsDNS1123Label(s.Enrollment.Namespace)) != 0 ||
		len(validation.IsDNS1123Subdomain(s.Enrollment.Name)) != 0 ||
		!cleanVolumePath(s.Resolver.KubeletRoot) || s.Resolver.Source == nil || s.Resolver.Runtime == nil {
		return nil, ErrUnauthorized
	}

	publicKey := append(ed25519.PublicKey(nil), s.SigningKey...)
	reserved := append([]string(nil), s.ReservedTopDirs...)
	verifier := GrantVerifier{
		Audience: s.Identity,
		Key: func(_ context.Context, id string) (ed25519.PublicKey, error) {
			if id != s.SigningKeyID {
				return nil, ErrUnauthorized
			}
			return publicKey, nil
		},
		Current: func(ctx context.Context, binding Binding) (bool, error) {
			switch binding.Request.Operation {
			case Read:
			case List:
				if binding.Request.Options.Depth > 1 {
					return false, ErrUnauthorized
				}
			default:
				return false, ErrUnauthorized
			}
			if binding.Target.Node != s.Node || !validRequest(binding.Request, reserved) {
				return false, ErrUnauthorized
			}
			volume, _, err := s.Enrollment.CurrentNodeFileVolume(ctx, binding.Target, binding.MountID)
			return err == nil && volume.ContainerPath == binding.MountPath && volume.PodName == binding.PodName, err
		},
		Live: s.Resolver.VerifyTarget,
	}
	return FileHTTPServer(tlsConfig, s.ClientIdentity, Dispatcher{
		Authorizer: Authorizer{Node: s.Node, Authority: verifier, ReservedTopDirs: reserved},
		Executor:   ReadMountExecutor{Resolver: s.Resolver, ReservedTopDirs: reserved},
	}, s.Parallel)
}
