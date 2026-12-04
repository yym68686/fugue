//go:build linux || darwin

package observability

import (
	"os"
	"syscall"
)

func lockLogCheckpointFile(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
}
