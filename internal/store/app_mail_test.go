package store

import (
	"testing"

	"fugue/internal/model"
)

func TestRouteBusinessSnapshotCapturesMailConfigurationAndBindings(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	cfg := model.MailPlatformConfig{MailflareAppID: "provider", Enabled: true}
	if err := s.AppMailIntent().SaveMailPlatformConfig(cfg); err != nil {
		t.Fatal(err)
	}
	input := model.AppMailBinding{AppID: "app", TenantID: "tenant", ProjectID: "project", Hostname: "app.apps.example.test", LocalPart: "support", State: "active"}
	binding, err := s.AppMailIntent().SaveAppMailBinding(input, 0)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := s.CaptureRouteBusinessSnapshot(t.Context())
	if err != nil || snapshot.MailPlatformConfig == nil || snapshot.MailPlatformConfig.MailflareAppID != cfg.MailflareAppID || len(snapshot.AppMailBindings) != 1 || snapshot.AppMailBindings[0].AppID != binding.AppID || snapshot.AppMailBindings[0].Generation != binding.Generation {
		t.Fatalf("mail omitted or changed in route snapshot: %v", err)
	}
}
