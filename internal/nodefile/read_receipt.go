package nodefile

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"time"
)

var (
	ErrReadPathNotFound  = errors.New("node file path not found")
	ErrReadPathWrongKind = errors.New("node file path has the wrong kind")
)

// ReadReceipt carries the content and metadata obtained from the same
// authorized file handle. A caller must not perform a second path lookup to
// reconstruct size or decide whether the returned content was truncated.
type ReadReceipt struct {
	Content    []byte    `json:"content"`
	Size       int64     `json:"size"`
	Mode       uint32    `json:"mode"`
	ModifiedAt time.Time `json:"modified_at"`
	Truncated  bool      `json:"truncated"`
}

func DecodeReadReceipt(raw []byte, limit int) (ReadReceipt, error) {
	if len(raw) == 0 || len(raw) > maxReceiptBytes || limit < 0 || limit > MaxWriteBytes {
		return ReadReceipt{}, ErrNodeFileUnavailable
	}
	var receipt ReadReceipt
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&receipt); err != nil || decoder.Decode(new(json.RawMessage)) != io.EOF ||
		receipt.Content == nil || receipt.Size < 0 || receipt.Mode&^uint32(0777) != 0 || receipt.ModifiedAt.IsZero() ||
		int64(len(receipt.Content)) != min(receipt.Size, int64(limit)) || receipt.Truncated != (receipt.Size > int64(limit)) {
		return ReadReceipt{}, ErrNodeFileUnavailable
	}
	return receipt, nil
}

// DirectoryEntry describes one direct child. Paths are relative to the
// authorized mount; symbolic links are reported but never followed.
type DirectoryEntry struct {
	Name       string    `json:"name"`
	Path       string    `json:"path"`
	Kind       string    `json:"kind"`
	Size       int64     `json:"size"`
	Mode       uint32    `json:"mode"`
	ModifiedAt time.Time `json:"modified_at"`
}
