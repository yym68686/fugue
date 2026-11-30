// Package contract defines the durable handoff between mail intent readers,
// the controller executor and its transactional persistence adapter.
package contract

import (
	"context"
	"time"

	"fugue/internal/model"
)

type ProviderStore interface {
	GetMailPlatformConfig() (model.MailPlatformConfig, error)
	GetApp(string) (model.App, error)
}

type IntentStore interface {
	ProviderStore
	SaveMailPlatformConfig(model.MailPlatformConfig) error
	GetAppMailBinding(string) (model.AppMailBinding, error)
	SaveAppMailBinding(model.AppMailBinding, uint64) (model.AppMailBinding, error)
	GetAppMailReconciliation(context.Context, string) (AppMailReconcileStatus, error)
}

type LeasedReconcileStore interface {
	GetAppMetadata(string) (model.App, error)
	ClaimAppMailReconciliation(context.Context) (AppMailReconcileLease, bool, error)
	CheckAppMailReconciliationLease(context.Context, AppMailReconcileLease) error
	RevokeAppMailReconciliation(context.Context, AppMailReconcileLease) error
	SaveAppMailReconciliationDNS(context.Context, AppMailReconcileLease, []model.AppMailDNSRecord) error
	FinishAppMailReconciliation(context.Context, AppMailReconcileLease, AppMailReconcileResult) (bool, error)
}

type ExecutorStore interface {
	ProviderStore
	LeasedReconcileStore
	PrepareAppMailReconciliation(context.Context) (AppMailReconcileControl, error)
	AppMailStandbyWitness(context.Context) (model.AppMailBinding, error)
}

type AppMailReconcileLease struct {
	Binding   model.AppMailBinding
	ID        string
	ExpiresAt time.Time
}

type AppMailReconcileResult string

const (
	AppMailReconcileSynced              AppMailReconcileResult = "synced"
	AppMailReconcileProviderUnavailable AppMailReconcileResult = "provider_unavailable"
	AppMailReconcileMetadataUnavailable AppMailReconcileResult = "metadata_unavailable"
	AppMailReconcileDesiredChanged      AppMailReconcileResult = "desired_changed"
)

type AppMailReconcileStatus struct {
	Generation    uint64
	NextAttemptAt time.Time
	AttemptCount  int
	LastSuccessAt *time.Time
	LastResult    AppMailReconcileResult
}

type AppMailReconcileControl struct {
	Owner  string
	Seeded bool
}
