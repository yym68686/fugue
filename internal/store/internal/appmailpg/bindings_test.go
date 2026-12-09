package appmailpg

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"fugue/internal/model"
	storecontract "fugue/internal/store/contract"
	"fugue/internal/testkit"
)

func TestAppMailStoreCASOwnershipAndPlatformInterlock(t *testing.T) {
	s := newRepositoryFixture(t, "")
	cfg := model.MailPlatformConfig{MailflareAppID: "provider", Enabled: true}
	testkit.NoErr(t, s.SaveMailPlatformConfig(cfg))
	b := model.AppMailBinding{AppID: "app", TenantID: "tenant", ProjectID: "project", Hostname: "app.apps.example.test", LocalPart: "support", State: "active"}
	b, err := s.SaveAppMailBinding(b, 0)
	testkit.Require(t, !(err != nil || b.Generation != 1 || b.CreatedAt.IsZero()), "initial binding", b, err)
	changed := b
	changed.TenantID = "other"
	if _, err = s.SaveAppMailBinding(changed, 1); !errors.Is(err, storecontract.ErrConflict) {
		t.Fatal("ownership changed", err)
	}
	var winners atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v := b
			v.State = "suspended"
			_, e := s.SaveAppMailBinding(v, 1)
			if e == nil {
				winners.Add(1)
			} else if !errors.Is(e, storecontract.ErrConflict) {
				t.Error(e)
			}
		}()
	}
	wg.Wait()
	if winners.Load() != 1 {
		t.Fatal("CAS winners", winners.Load())
	}
	if err = s.SaveMailPlatformConfig(model.MailPlatformConfig{MailflareAppID: "replacement", Enabled: true}); !errors.Is(err, storecontract.ErrConflict) {
		t.Fatal("provider replaced with live binding", err)
	}
	if err = s.SaveMailPlatformConfig(model.MailPlatformConfig{MailflareAppID: "provider", Enabled: false}); !errors.Is(err, storecontract.ErrConflict) {
		t.Fatal("platform disabled with live binding", err)
	}
	b.State = "revoked"
	b, err = s.SaveAppMailBinding(b, 2)
	testkit.NoErr(t, err)
	b.State = "active"
	if _, err = s.SaveAppMailBinding(b, 3); !errors.Is(err, storecontract.ErrConflict) {
		t.Fatal("tombstone resurrected", err)
	}
	testkit.NoErr(t, s.SaveMailPlatformConfig(model.MailPlatformConfig{MailflareAppID: "provider", Enabled: false}))
	b.AppID = "new-app"
	if _, err = s.SaveAppMailBinding(b, 0); !errors.Is(err, storecontract.ErrConflict) {
		t.Fatal("disabled platform accepted binding", err)
	}
}
