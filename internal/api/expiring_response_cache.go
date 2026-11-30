package api

import (
	"time"

	"fugue/internal/api/internal/responsecache"
)

type expiringResponseCache[T any] = responsecache.Cache[T]

func newExpiringResponseCache[T any](ttl time.Duration) expiringResponseCache[T] {
	return responsecache.New[T](ttl, nil)
}
