package store

import (
	"fugue/internal/appmail/contract"
	"fugue/internal/model"
	"fugue/internal/store/internal/appmailpg"
)

type mailRepository struct {
	appmailpg.Repository
	apps *Store
}

func (r mailRepository) GetApp(id string) (model.App, error) {
	return r.apps.GetApp(id)
}

func (r mailRepository) GetAppMetadata(id string) (model.App, error) {
	return r.apps.GetAppMetadata(id)
}

func (s *Store) mailRepository() mailRepository {
	return mailRepository{Repository: appmailpg.New(s.db, mapDBErr), apps: s}
}

func (s *Store) AppMailIntent() contract.IntentStore {
	return struct{ contract.IntentStore }{s.mailRepository()}
}

func (s *Store) AppMailExecutor() contract.ExecutorStore {
	return struct{ contract.ExecutorStore }{s.mailRepository()}
}
