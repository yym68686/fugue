package releaseguardian

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"

	"fugue/internal/declarativerelease"
	"fugue/internal/productioncontrol"
	admission "k8s.io/api/admissionregistration/v1"
	"k8s.io/client-go/kubernetes"
)

// RegistryRehomeCompanionFreeze contains an exact denial policy for each
// static permissions companion. It grants nobody a write exception,
// including the prospective Deployment writer and the legacy runner.
// Rendering is offline and is not permission to install the policies.
func RegistryRehomeCompanionFreeze(raw []byte, pin string, submission productioncontrol.Submission, intent string) ([]KubeCutoverPolicy, error) {
	_, _, pairs, err := registryRehomeCompanionFreeze(raw, pin, submission, intent)
	return pairs, err
}

func registryRehomeCompanionFreeze(raw []byte, pin string, submission productioncontrol.Submission, intent string) (verifiedReleaseRecoveryArchive, RegistryRehomeReview, []KubeCutoverPolicy, error) {
	fail := func(err error) (verifiedReleaseRecoveryArchive, RegistryRehomeReview, []KubeCutoverPolicy, error) {
		return verifiedReleaseRecoveryArchive{}, RegistryRehomeReview{}, nil, err
	}
	got, err := submission.Intent.Digest()
	if err != nil || got != intent {
		return fail(errors.New("permissions freeze requires the exact reviewed intent"))
	}
	review, err := InspectRegistryRehomeSubmission(submission)
	if err != nil || len(review.Draft.RBAC) == 0 {
		return fail(errors.Join(errors.New("permissions freeze requires a reviewed rehome with static permissions companions"), err))
	}
	archive, err := readReleaseRecoveryArchive(raw, pin)
	if err != nil {
		return fail(err)
	}
	if _, _, err := deriveRegistryRehomeRecovery(archive, review); err != nil {
		return fail(err)
	}
	pairs, err := registryRehomeCompanionPolicies(review)
	if err != nil {
		return fail(err)
	}
	return archive, review, pairs, nil
}

func registryRehomeCompanionPolicies(review RegistryRehomeReview) ([]KubeCutoverPolicy, error) {
	if len(review.Draft.RBAC) == 0 {
		return nil, nil
	}
	pairs := make([]KubeCutoverPolicy, 0, len(review.Draft.RBAC))
	for _, companion := range review.Draft.RBAC {
		pair, err := registryRehomeCompanionPolicy(companion.Identity)
		if err != nil {
			return nil, err
		}
		pairs = append(pairs, pair)
	}
	return pairs, nil
}

// verifyFrozenRegistryRehomeCompanions checks the sealed permission objects
// independently of the Deployment image. The original Deployment template
// is no longer the expected live source after a successful registry move.
// The caller must bind the review to the verified archive first.
func verifyFrozenRegistryRehomeCompanions(ctx context.Context, client kubernetes.Interface,
	review RegistryRehomeReview, archive verifiedReleaseRecoveryArchive) error {
	if len(review.Draft.RBAC) == 0 && len(review.Source.RBAC) == 0 {
		return nil
	}
	if len(review.Draft.RBAC) != len(review.Source.RBAC) {
		return errors.New("frozen registry rehome permissions do not match the reviewed source")
	}
	pairs, err := registryRehomeCompanionPolicies(review)
	if err != nil {
		return err
	}
	if err := VerifyKubeCutoverPolicyPairs(ctx, client, pairs); err != nil {
		return fmt.Errorf("registry rehome permissions freeze readback: %w", err)
	}
	for i, decl := range review.Draft.RBAC {
		wanted, err := declarativerelease.ResourceSetItem(archive.forward.forward, decl.Identity)
		if err != nil {
			return err
		}
		shape, err := registryRehomeCompanionShape(wanted, decl.Identity, review.Draft.Workload.Namespace)
		if err != nil || shape != decl {
			return errors.Join(errors.New("frozen permissions declaration differs from its sealed archive"), err)
		}
		got, err := readRegistryRehomeRBAC(ctx, client, decl.Identity, wanted, decl)
		if err != nil || got != review.Source.RBAC[i] {
			return errors.Join(fmt.Errorf("frozen registry rehome companion %s %s differs from the reviewed source",
				decl.Identity.Kind, decl.Identity.Name), err)
		}
	}
	return nil
}

func registryRehomeCompanionPolicy(id declarativerelease.ResourceIdentity) (KubeCutoverPolicy, error) {
	group, resource, ok := registryRehomeRBACResource(id)
	if !ok {
		return KubeCutoverPolicy{}, errors.New("permissions freeze cannot include an unsupported companion")
	}
	name := "fugue-rehome-permissions-" + digest([]byte("v1\x00" + registryRehomeRBACOrder(id)))[7:27]
	pair := makeCutoverPolicy(name, id.Namespace, group, []string{resource},
		"variables.targetName == "+strconv.Quote(id.Name), "false", nil)
	// Only the named object is protected. Use the object's name as
	// well as request.name for CREATE, and oldObject for DELETE.
	// An unrelated generated name must not be blocked by this fence.
	pair.Policy.Spec.Validations[0].Expression = "variables.targetName != " + strconv.Quote(id.Name)
	pair.Policy.Spec.Validations[0].Message = "Fugue permissions freeze denies mutation of this sealed companion"
	if id.Namespace == "" {
		cluster := admission.ClusterScope
		pair.Policy.Spec.MatchConstraints.ResourceRules[0].Scope = &cluster
		pair.Policy.Spec.MatchConditions = nil
	}
	return pair, nil
}

// ObserveRegistryRehomeCompanionFreeze verifies installed policies and
// brackets that read with the same pinned source observations that produced
// the review. Persisted policy readback is not evidence that every API
// endpoint enforces it, or that legacy permissions and requests are gone.
func ObserveRegistryRehomeCompanionFreeze(ctx context.Context, client kubernetes.Interface,
	raw []byte, pin string, submission productioncontrol.Submission, intent string) ([]KubeCutoverPolicy, error) {
	archive, review, pairs, err := registryRehomeCompanionFreeze(raw, pin, submission, intent)
	if err != nil {
		return nil, err
	}
	recheck := func() error {
		source, err := observeRegistryRehomeSource(ctx, client, archive, review.Source.Key.Group)
		if err != nil || !reflect.DeepEqual(source, review.Source) {
			return errors.Join(errors.New("permissions freeze differs from the reviewed live source"), err)
		}
		return nil
	}
	if err := recheck(); err != nil {
		return nil, err
	}
	if err := VerifyKubeCutoverPolicyPairs(ctx, client, pairs); err != nil {
		return nil, err
	}
	if err := recheck(); err != nil {
		return nil, err
	}
	return pairs, nil
}
