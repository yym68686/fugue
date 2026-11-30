// Package appmailpg owns application-mail persistence and its transactions.
package appmailpg

import "database/sql"

type Repository struct {
	db       *sql.DB
	mapError func(error) error
}

func New(db *sql.DB, mapError func(error) error) Repository {
	return Repository{db: db, mapError: mapError}
}
