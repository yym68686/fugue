package observability

import (
	"bytes"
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

// VerifyLogCheckpointDirectory exercises the real mounted filesystem before
// the replacement collector becomes ready, without touching the live slots.
func VerifyLogCheckpointDirectory(directory string) error {
	if err := validateLogCheckpointDirectory(directory); err != nil {
		return err
	}
	tmp, err := os.MkdirTemp(directory, ".volume-probe-")
	if err != nil {
		return err
	}
	defer func() {
		_ = os.Remove(filepath.Join(tmp, "positions-a.json"))
		_ = os.Remove(filepath.Join(tmp, ".positions.next"))
		_ = os.Remove(filepath.Join(tmp, ".writer.lock"))
		_ = os.Remove(tmp)
	}()
	probe := &logCheckpoint{directory: tmp}
	unlock, err := probe.lockCheckpointDirectory()
	if err != nil {
		return err
	}
	defer unlock()
	// A filesystem that accepts competing writers cannot safely fence slots.
	if unexpectedUnlock, err := probe.lockCheckpointDirectory(); err == nil {
		unexpectedUnlock()
		return errors.New("log checkpoint volume did not enforce an exclusive lock")
	}
	raw := []byte(`{"v":1,"s":{}}`)
	pointer, err := probe.stageDiskCheckpoint(&coordinationv1.Lease{}, raw)
	if err != nil {
		return err
	}
	got, err := probe.readDiskCheckpoint(pointer)
	if err != nil {
		return err
	}
	if !bytes.Equal(got, raw) {
		return errors.New("log checkpoint probe read different bytes than it wrote")
	}
	return nil
}

// The directory must be a dedicated, persistent filesystem with reliable
// flock, atomic rename, and fsync semantics. Never share it between Leases.
func (s *logCheckpoint) lockCheckpointDirectory() (func(), error) {
	if s.directory == "" {
		return func() {}, nil
	}
	if err := validateLogCheckpointDirectory(s.directory); err != nil {
		return nil, err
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

func validateLogCheckpointDirectory(directory string) error {
	if !filepath.IsAbs(directory) || filepath.Clean(directory) != directory || directory == string(filepath.Separator) {
		return errors.New("log checkpoint directory must be an absolute dedicated path")
	}
	info, err := os.Lstat(directory)
	if err != nil {
		return fmt.Errorf("stat log checkpoint directory: %w", err)
	}
	if !info.IsDir() || info.Mode().Perm()&0022 != 0 {
		return errors.New("log checkpoint directory must be a real directory without group or other writes")
	}
	return nil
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
	if !info.Mode().IsRegular() || info.Size() > logCheckpointMaximumDiskBytes {
		return nil, errors.New("invalid committed log checkpoint file")
	}
	raw, err := io.ReadAll(io.LimitReader(f, logCheckpointMaximumDiskBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > logCheckpointMaximumDiskBytes || checkpointPayloadDigest(raw) != digest {
		return nil, errors.New("committed log checkpoint checksum mismatch")
	}
	return raw, nil
}

func checkpointPayloadDigest(raw []byte) string {
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}

func (s *logCheckpoint) stageDiskCheckpoint(lease *coordinationv1.Lease, raw []byte) (string, error) {
	digest := checkpointPayloadDigest(raw)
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
