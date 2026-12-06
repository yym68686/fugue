package observability

import (
	"context"
	"errors"
	"time"

	"fugue/internal/kubelease"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coordinationclient "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/rest"
)

// RestoreKubernetesLogCheckpointToLease is a one-shot maintenance operation;
// the collector must be stopped before running it. The old image must not be
// started until this operation has successfully restored its readable format.
func RestoreKubernetesLogCheckpointToLease(ctx context.Context, namespace, name, directory string) error {
	if directory == "" {
		return errors.New("restoring a log checkpoint requires its dedicated directory")
	}
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return err
	}
	client, err := coordinationclient.NewForConfig(cfg)
	if err != nil {
		return err
	}
	store, err := newLogCheckpoint(client.Leases(namespace), namespace, name)
	if err != nil {
		return err
	}
	store.directory = directory
	return store.restoreToLease(ctx, time.Now().UTC())
}

func (s *logCheckpoint) restoreToLease(ctx context.Context, now time.Time) error {
	unlock, err := s.lockCheckpointDirectory()
	if err != nil {
		return err
	}
	defer unlock()
	live, err := s.client.Get(ctx, s.name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if live.Spec.HolderIdentity != nil && *live.Spec.HolderIdentity != "" && !kubelease.Expired(*live, now) {
		return errors.New("cannot restore log positions while a collector owns the Lease")
	}
	if live.Annotations[logCheckpointCohortAnnotation] != "" {
		return errors.New("cannot restore legacy positions across an active cohort boundary")
	}
	pointer := live.Annotations[logCheckpointPointerAnnotation]
	if pointer == "" {
		// An earlier command may have committed even if its response was lost.
		state, err := decodeLogCheckpoint(live.Annotations[logCheckpointAnnotation])
		if err != nil {
			return err
		}
		if state.Version != 1 {
			return errors.New("cannot restore a non-legacy log checkpoint")
		}
		return nil
	}
	if live.Annotations[logCheckpointAnnotation] != "" {
		return errors.New("log checkpoint Lease contains both external and legacy positions")
	}
	raw, err := s.readDiskCheckpoint(pointer)
	if err != nil {
		return err
	}
	state, err := decodeLogCheckpoint(string(raw))
	if err != nil {
		return err
	}
	if state.Version != 1 {
		return errors.New("cannot restore legacy positions across an active cohort boundary")
	}
	live.Annotations[logCheckpointAnnotation] = string(raw)
	delete(live.Annotations, logCheckpointPointerAnnotation)
	empty := ""
	live.Spec.HolderIdentity = &empty
	// ResourceVersion CAS also fences a racing legacy collector that does not
	// take the file lock. If this update fails, the selected disk slot is intact.
	_, err = s.client.Update(ctx, live, metav1.UpdateOptions{})
	return err
}
