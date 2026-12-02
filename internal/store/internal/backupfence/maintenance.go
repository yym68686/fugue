package backupfence

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"time"
)

const MaintenanceOwnerKey = "backup-maintenance-writer/v1"

// TryMaintenanceLock binds a nonblocking advisory lock to the caller's session.
func TryMaintenanceLock(ctx context.Context, conn *sql.Conn, key string, shared bool) (bool, func(), error) {
	lock, unlock := `SELECT pg_try_advisory_lock(hashtextextended($1,0))`, `SELECT pg_advisory_unlock(hashtextextended($1,0))`
	if shared {
		lock, unlock = `SELECT pg_try_advisory_lock_shared(hashtextextended($1,0))`, `SELECT pg_advisory_unlock_shared(hashtextextended($1,0))`
	}
	var acquired bool
	err := conn.QueryRowContext(ctx, lock, key).Scan(&acquired)
	if err != nil {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		return false, nil, err
	}
	return acquired, func() {
		finish, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		var released bool
		if err := conn.QueryRowContext(finish, unlock, key).Scan(&released); err != nil || !released {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
	}, nil
}
