package nodefile

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

func validWriteDescription(payload WritePayload) bool {
	if payload.Bytes < 0 || payload.Bytes > MaxWriteBytes || payload.Mode&^uint32(0777) != 0 ||
		len(payload.SHA256) != sha256.Size*2 || strings.ToLower(payload.SHA256) != payload.SHA256 {
		return false
	}
	_, err := hex.DecodeString(payload.SHA256)
	return err == nil
}

const MaxWriteBytes = 1 << 20

// WritePayload is authenticated as part of the grant. Bind all fields that
// affect disk state; authorizing only a pathname would allow changed bytes or
// changed permissions to be sent with an intercepted or reused grant.
type WritePayload struct {
	Bytes        int
	SHA256       string
	Mode         uint32
	MkdirParents bool
}

func DescribeWrite(data []byte, mode uint32, parents bool) (WritePayload, error) {
	if len(data) > MaxWriteBytes || mode&^uint32(0777) != 0 {
		return WritePayload{}, ErrUnauthorized
	}
	digest := sha256.Sum256(data)
	return WritePayload{Bytes: len(data), SHA256: hex.EncodeToString(digest[:]), Mode: mode, MkdirParents: parents}, nil
}

// ValidateWrite denies absent or ambiguous write payloads (including when
// data is empty). It does not resolve an operating system path.
func ValidateWrite(expected WritePayload, data []byte, mode uint32, parents bool) error {
	got, err := DescribeWrite(data, mode, parents)
	if err != nil || expected != got {
		return ErrUnauthorized
	}
	return nil
}
