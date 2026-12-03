package config

// AppMemoryLimitResizeEnabled controls admission of new automatic no-restart
// memory limit increases. It does not cancel already journaled operations.
func AppMemoryLimitResizeEnabled() bool {
	return getenvBool("FUGUE_APP_MEMORY_LIMIT_RESIZE_ENABLED", true)
}
