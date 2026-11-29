package productioncontrol

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
)

// WitnessDirectory reads retained evidence within the independently mounted
// directory. Opening it grants no authority to append evidence or settle.
type WitnessDirectory struct{ root *os.Root }

func OpenWitnessDirectory(path string) (*WitnessDirectory, error) {
	if !filepath.IsAbs(path) {
		return nil, errors.New("independent witness directory must be an absolute path")
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, errors.New("independent witness directory is unavailable")
	}
	return &WitnessDirectory{root}, nil
}

func (s *WitnessDirectory) Close() error { return s.root.Close() }

func (s *WitnessDirectory) ReadExecutionWitness(ctx context.Context, ref string) ([]byte, error) {
	return s.readRecord(ctx, ref, MaxWitnessBytes)
}

func (s *WitnessDirectory) verifyEvidenceRecord(ctx context.Context, ref string) error {
	raw, err := s.readRecord(ctx, ref, MaxPayloadBytes)
	if err != nil {
		return err
	}
	if digest(raw) != ref {
		return errors.New("retained production evidence differs from its digest")
	}
	return nil
}

func (s *WitnessDirectory) readRecord(ctx context.Context, ref string, limit int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !digestPattern.MatchString(ref) {
		return nil, errors.New("invalid provider witness digest")
	}
	file, err := s.root.OpenFile(ref[len("sha256:"):]+".json", os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, errors.New("provider witness is unavailable")
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() < 1 || info.Size() > limit {
		return nil, errors.New("invalid provider evidence file")
	}
	raw, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil || len(raw) == 0 || int64(len(raw)) > limit {
		return nil, errors.New("could not read bounded provider evidence")
	}
	return raw, nil
}
