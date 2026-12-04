package observability

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	coordinationv1 "k8s.io/api/coordination/v1"
)

// The directory must be a dedicated, persistent filesystem with reliable
// flock, atomic rename, and fsync semantics. Never share it between Leases.
func (s *logCheckpoint) lockCheckpointDirectory() (func(), error) {
	if s.directory == "" {
		return func() {}, nil
	}
	if !filepath.IsAbs(s.directory) || filepath.Clean(s.directory) != s.directory || s.directory == string(filepath.Separator) {
		return nil, errors.New("log checkpoint directory must be an absolute dedicated path")
	}
	info, err := os.Stat(s.directory)
	if err != nil {
		return nil, fmt.Errorf("stat log checkpoint directory: %w", err)
	}
	if !info.IsDir() || info.Mode().Perm()&0022 != 0 {
		return nil, errors.New("log checkpoint directory must not allow group or other writes")
	}
	f, err := os.OpenFile(filepath.Join(s.directory, ".writer.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := lockLogCheckpointFile(f); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("lock log checkpoint directory: %w", err)
	}
	return func() { _ = f.Close() }, nil
}

func logCheckpointSlot(pointer string) (name, digest string, err error) {
	slot, checksum, found := strings.Cut(pointer, ":")
	raw, decodeErr := hex.DecodeString(checksum)
	if !found || (slot != "a" && slot != "b") || len(raw) != sha256.Size || decodeErr != nil {
		return "", "", errors.New("invalid log checkpoint pointer")
	}
	return slot, checksum, nil
}

func (s *logCheckpoint) readCommittedCheckpoint(lease *coordinationv1.Lease) (logCheckpointState, error) {
	pointer := lease.Annotations[logCheckpointPointerAnnotation]
	if pointer == "" {
		return decodeLogCheckpoint(lease.Annotations[logCheckpointAnnotation])
	}
	var zero logCheckpointState
	if s.directory == "" || lease.Annotations[logCheckpointAnnotation] != "" {
		return zero, errors.New("external log checkpoint requires its dedicated directory and no legacy payload")
	}
	raw, err := s.readDiskCheckpoint(pointer)
	if err != nil {
		return zero, err
	}
	return decodeLogCheckpoint(string(raw))
}

func (s *logCheckpoint) readDiskCheckpoint(pointer string) ([]byte, error) {
	slot, digest, err := logCheckpointSlot(pointer)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(filepath.Join(s.directory, "positions-"+slot+".json"))
	if err != nil {
		return nil, fmt.Errorf("open committed log checkpoint: %w", err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > logCheckpointLimit {
		return nil, errors.New("invalid committed log checkpoint file")
	}
	raw, err := io.ReadAll(io.LimitReader(f, logCheckpointLimit+1))
	if err != nil {
		return nil, err
	}
	if fmt.Sprintf("%x", sha256.Sum256(raw)) != digest {
		return nil, errors.New("committed log checkpoint checksum mismatch")
	}
	return raw, nil
}

func (s *logCheckpoint) stageDiskCheckpoint(lease *coordinationv1.Lease, raw []byte) (string, error) {
	digest := fmt.Sprintf("%x", sha256.Sum256(raw))
	slot := "a"
	if current := lease.Annotations[logCheckpointPointerAnnotation]; current != "" {
		active, checksum, err := logCheckpointSlot(current)
		if err != nil {
			return "", err
		}
		if checksum == digest {
			// Verify that the selected copy still exists before extending a lease
			// (e.g. if the persistent volume disappeared between cycles).
			_, err := s.readCommittedCheckpoint(lease)
			return current, err
		}
		if active == "a" {
			slot = "b"
		}
	}
	// Write only the inactive slot. An interrupted or rejected CAS leaves
	// the old committed pointer and old bytes intact. Reuse one scratch file.
	root, err := os.OpenRoot(s.directory)
	if err != nil {
		return "", err
	}
	defer root.Close()
	const scratch = ".positions.next"
	if err := root.Remove(scratch); err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	f, err := root.OpenFile(scratch, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return "", err
	}
	_, writeErr := f.Write(raw)
	var syncErr error
	if writeErr == nil {
		syncErr = f.Sync()
	}
	if err := errors.Join(writeErr, syncErr, f.Close()); err != nil {
		return "", err
	}
	if err := root.Rename(scratch, "positions-"+slot+".json"); err != nil {
		return "", err
	}
	dir, err := root.Open(".")
	if err != nil {
		return "", err
	}
	defer dir.Close()
	if err := dir.Sync(); err != nil {
		return "", err
	}
	return slot + ":" + digest, nil
}
