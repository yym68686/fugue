//go:build !linux && !darwin

package observability

import (
	"errors"
	"os"
)

func lockLogCheckpointFile(_ *os.File) error {
	return errors.New("external log checkpoint requires filesystem locking support")
}
