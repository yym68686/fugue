package producerobservation

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformproducer"
)

// The fake models durable occupancy and disconnected clients, not the SQL CAS.
// Real PostgreSQL tests separately exercise atomic registration/close/crashes.
type captureParticipantTestStore struct {
	mu               sync.Mutex
	registered       string
	registration     error
	works            map[string]platformproducer.CaptureWork
	finishes         int
	closeCalls       int
	failedFinish     bool
	admissionEntered chan struct{}
	admissionRelease chan struct{}
	scopes           []string
	extensions       int
	extensionError   error
	extensionEntered chan struct{}
	extensionRelease chan struct{}
	exitScopes       []string
}

func (db *captureParticipantTestStore) RegisterProducerCaptureParticipant(_ context.Context, p platformproducer.CaptureParticipant, _ model.Principal) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.registration != nil {
		return db.registration
	}
	db.registered, db.works = p.ID, map[string]platformproducer.CaptureWork{}
	db.scopes = slices.Clone(p.Scopes)
	return nil
}

func (db *captureParticipantTestStore) AddProducerCaptureParticipantScopes(_ context.Context, p platformproducer.CaptureParticipant, _ model.Principal) (platformproducer.CaptureParticipant, error) {
	if db.extensionEntered != nil {
		close(db.extensionEntered)
		<-db.extensionRelease
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	db.extensions++
	if p.ID != db.registered {
		return platformproducer.CaptureParticipant{}, fmt.Errorf("unknown boot")
	}
	for _, scope := range p.Scopes {
		if !slices.Contains(db.scopes, scope) {
			db.scopes = append(db.scopes, scope)
		}
	}
	// A failure here represents commit succeeding before the reply is lost.
	if db.extensionError != nil {
		return platformproducer.CaptureParticipant{}, db.extensionError
	}
	return platformproducer.CaptureParticipant{ID: p.ID, Scopes: slices.Clone(db.scopes)}, nil
}

func (db *captureParticipantTestStore) GetProducerCaptureParticipant(_ context.Context, id string, _ model.Principal) (platformproducer.CaptureParticipant, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if id != db.registered {
		return platformproducer.CaptureParticipant{}, fmt.Errorf("unknown boot")
	}
	return platformproducer.CaptureParticipant{ID: id, Scopes: slices.Clone(db.scopes)}, nil
}

func (db *captureParticipantTestStore) BeginProducerCapture(_ context.Context, id, scope string, policy model.PlatformPublicationPrecondition, _ model.Principal) (platformproducer.CaptureWork, bool, error) {
	if db.admissionEntered != nil {
		close(db.admissionEntered)
		<-db.admissionRelease
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if id != db.registered || !slices.Contains(db.scopes, scope) {
		return platformproducer.CaptureWork{}, false, fmt.Errorf("not enrolled")
	}
	w := platformproducer.CaptureWork{ID: model.NewID("capture"), ParticipantID: id, Scope: scope, Policy: policy}
	db.works[w.ID] = w
	return w, false, nil
}

func TestCaptureParticipantCloseDoesNotWaitBehindAdmissionIO(t *testing.T) {
	db := &captureParticipantTestStore{admissionEntered: make(chan struct{}), admissionRelease: make(chan struct{})}
	p, err := newCaptureParticipant(t.Context(), db, "producer-boot-test", []string{platformproducer.Scope})
	if err != nil {
		t.Fatal(err)
	}
	type admission struct {
		finish func(context.Context) error
		err    error
	}
	result := make(chan admission, 1)
	go func() {
		finish, _, err := p.admit(t.Context(), platformproducer.Scope, model.PlatformPublicationPrecondition{})
		result <- admission{finish, err}
	}()
	<-db.admissionEntered
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	closed := make(chan error, 1)
	go func() { closed <- p.close(ctx) }()
	select {
	case err := <-closed:
		if err == nil {
			t.Error("pending admission was declared joined")
		}
	case <-time.After(2 * time.Second):
		// Always release the fake I/O, even if a regression blocks the close.
		close(db.admissionRelease)
		<-result
		t.Fatal("canceled close blocked behind admission I/O")
	}
	close(db.admissionRelease)
	admitted := <-result
	if admitted.err != nil || admitted.finish == nil {
		t.Fatal("already reserved attempt was canceled by close", admitted.err)
	}
	if err := admitted.finish(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := p.close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func (db *captureParticipantTestStore) FinishProducerCapture(_ context.Context, w platformproducer.CaptureWork, _ model.Principal) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.finishes++
	if db.failedFinish {
		return fmt.Errorf("uncertain finish")
	}
	delete(db.works, w.ID)
	return nil
}

func (db *captureParticipantTestStore) CloseProducerCaptureParticipant(_ context.Context, p platformproducer.CaptureParticipant, _ model.Principal) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.closeCalls++
	db.exitScopes = slices.Clone(p.Scopes)
	if len(p.Scopes) != len(db.scopes) {
		return fmt.Errorf("incomplete scope roster")
	}
	for _, scope := range db.scopes {
		if !slices.Contains(p.Scopes, scope) {
			return fmt.Errorf("wrong scope roster")
		}
	}
	if len(db.works) != 0 {
		return fmt.Errorf("durable occupancy remains")
	}
	return nil
}

func TestCaptureParticipantDynamicScopesAndUncertainEnrollmentExit(t *testing.T) {
	for _, uncertain := range []bool{false, true} {
		t.Run(fmt.Sprint(uncertain), func(t *testing.T) {
			db := &captureParticipantTestStore{}
			if uncertain {
				db.extensionError = fmt.Errorf("commit reply lost")
			}
			p, err := newCaptureParticipant(t.Context(), db, "producer-boot-test", []string{platformproducer.Scope})
			if err != nil {
				t.Fatal(err)
			}
			const scope = platformproducer.Scope + ":zone-alpha"
			finish, deferred, err := p.admit(t.Context(), scope, model.PlatformPublicationPrecondition{})
			if deferred || (err != nil) != uncertain || (finish == nil) != uncertain {
				t.Fatal("uncertain registration admitted work or known scope refused", deferred, err)
			}
			if uncertain {
				if len(db.works) != 0 || slices.Contains(p.identity.Scopes, scope) {
					t.Fatal("uncertain reply was treated as acknowledged enrollment")
				}
			} else {
				if len(db.works) != 1 || !slices.Contains(p.identity.Scopes, scope) {
					t.Fatal("capture bypassed scope enrollment")
				}
				if err := finish(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if err := p.close(t.Context()); err != nil || !p.closed || !slices.Contains(db.exitScopes, scope) {
				t.Fatal("exit did not read the entire committed roster", err)
			}
		})
	}
}

func TestCaptureParticipantCloseJoinsPendingScopeEnrollment(t *testing.T) {
	db := &captureParticipantTestStore{extensionEntered: make(chan struct{}), extensionRelease: make(chan struct{})}
	p, err := newCaptureParticipant(t.Context(), db, "producer-boot-test", []string{platformproducer.Scope})
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		finish, _, err := p.admit(t.Context(), platformproducer.Scope+":zone-beta", model.PlatformPublicationPrecondition{})
		if err == nil {
			err = finish(t.Context())
		}
		result <- err
	}()
	<-db.extensionEntered
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	closed := make(chan error, 1)
	go func() { closed <- p.close(ctx) }()
	select {
	case err := <-closed:
		if err == nil {
			t.Error("pending enrollment was declared joined")
		}
	case <-time.After(2 * time.Second):
		close(db.extensionRelease)
		<-result
		t.Fatal("close blocked behind enrollment I/O")
	}
	if db.closeCalls != 0 {
		t.Fatal("durable close ran before scope enrollment joined")
	}
	close(db.extensionRelease)
	if err := <-result; err != nil {
		t.Fatal("closing canceled an already reserved attempt", err)
	}
	if err := p.close(t.Context()); err != nil || len(db.exitScopes) != 2 {
		t.Fatal("full dynamic roster did not close", err)
	}
}

func TestCaptureParticipantConcurrentDynamicScopes(t *testing.T) {
	db := &captureParticipantTestStore{}
	p, err := newCaptureParticipant(t.Context(), db, "producer-boot-test", []string{platformproducer.Scope})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Go(func() {
			finish, deferred, err := p.admit(t.Context(), fmt.Sprintf("%s:zone-%d", platformproducer.Scope, i), model.PlatformPublicationPrecondition{})
			if err != nil || deferred || finish == nil {
				t.Errorf("dynamic admission: %t %v", deferred, err)
				return
			}
			if err := finish(t.Context()); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if len(p.identity.Scopes) != 13 || len(db.scopes) != 13 {
		t.Fatal("an older enrollment reply erased a new scope")
	}
	if err := p.close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestCaptureParticipantJoinPreservesOccupiedWorkAndNoCancellation(t *testing.T) {
	for _, failedFinish := range []bool{false, true} {
		t.Run(fmt.Sprint(failedFinish), func(t *testing.T) {
			db := &captureParticipantTestStore{failedFinish: failedFinish}
			p, err := newCaptureParticipant(t.Context(), db, "producer-boot-test", []string{platformproducer.Scope})
			if err != nil {
				t.Fatal(err)
			}
			finishes := make(chan func(context.Context) error, 12)
			var wg sync.WaitGroup
			for range cap(finishes) {
				wg.Go(func() {
					finish, deferred, err := p.admit(t.Context(), platformproducer.Scope, model.PlatformPublicationPrecondition{})
					if err != nil || deferred || finish == nil {
						t.Errorf("admission: %t %v", deferred, err)
						return
					}
					finishes <- finish
				})
			}
			wg.Wait()
			close(finishes)
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if err := p.close(ctx); err == nil {
				t.Fatal("close silently completed occupied work")
			}
			if db.closeCalls != 0 || len(db.works) != cap(finishes) {
				t.Fatal("close reached durable exit before local work joined")
			}
			if _, _, err := p.admit(t.Context(), platformproducer.Scope, model.PlatformPublicationPrecondition{}); err == nil {
				t.Fatal("closing process admitted later work")
			}
			for finish := range finishes {
				wg.Go(func() {
					if err := finish(t.Context()); (err != nil) != failedFinish {
						t.Errorf("finish: %v", err)
					}
					if err := finish(t.Context()); err == nil {
						t.Error("completion handle was consumed twice")
					}
				})
			}
			wg.Wait()
			if err := p.close(t.Context()); (err != nil) != failedFinish {
				t.Fatal("close did not preserve durable result", err)
			}
			if db.finishes != cap(finishes) || p.closed == failedFinish {
				t.Fatal("duplicate completion or fabricated participant close")
			}
		})
	}
}

func TestCaptureParticipantRefusesUncertainRegistrationAndLateInstall(t *testing.T) {
	db := &captureParticipantTestStore{registration: fmt.Errorf("uncertain registration")}
	if p, err := newCaptureParticipant(t.Context(), db, "producer-boot-test", []string{platformproducer.Scope}); err == nil || p != nil {
		t.Fatal("uncertain registration granted capture")
	}
	var s Capture
	if err := s.Configure(t.Context(), db, []string{platformproducer.Scope}); err == nil || s.Admission() != nil {
		t.Fatal("uncertain enrollment installed capture admission")
	}
	s.Start()
	if err := s.Configure(t.Context(), &captureParticipantTestStore{}, []string{platformproducer.Scope}); err == nil {
		t.Fatal("capture boundary retrofitted after work could have started")
	}
}

func captureSnapshot(t *testing.T, capture *Capture) Observation {
	t.Helper()
	value, err := capture.Observe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return value.(Observation)
}

func TestProducerRuntimeConcurrentSnapshotsAndEnrollmentBinding(t *testing.T) {
	var s Capture
	r := s.Runtime()
	db := &captureParticipantTestStore{}
	if err := s.Configure(t.Context(), db, []string{platformproducer.Scope}); err != nil {
		t.Fatal(err)
	}
	finish, _, err := s.Admission()(t.Context(), platformproducer.Scope, model.PlatformPublicationPrecondition{})
	if err != nil {
		t.Fatal(err)
	}
	observed := captureSnapshot(t, &s)
	if observed.Participant.ID != observed.BootID || observed.Participant.LocalAttempts != 1 || observed.Participant.Closed || !observed.AdmissionInstalled {
		t.Fatal("enrollment is not bound to the observed boot", observed)
	}
	observed.Participant.Scopes[0] = "mutated-copy"
	if captureSnapshot(t, &s).Participant.Scopes[0] != platformproducer.Scope {
		t.Fatal("caller mutated participant scopes")
	}
	var wg sync.WaitGroup
	for range 24 {
		wg.Go(func() {
			returned := r.Input(platformproducer.Scope)
			defer returned()
			// Concurrent readers may receive the documented bounded refusal;
			// refusal must not leak a function lifetime or stop business work.
			_, _ = s.Observe(t.Context())
		})
	}
	wg.Wait()
	if err := finish(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	closed := captureSnapshot(t, &s)
	if closed.NewInput != (Calls{Started: 24, Returned: 24}) || !closed.Participant.Closed || closed.Participant.LocalAttempts != 0 {
		t.Fatal("concurrent lifetimes or close observation differ", closed)
	}
	s.setup.Lock()
	_, err = s.Observe(t.Context())
	s.setup.Unlock()
	if err == nil {
		t.Fatal("observation waited through private setup contention")
	}
}
