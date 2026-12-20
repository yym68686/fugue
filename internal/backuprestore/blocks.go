package backuprestore

import (
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"

	k8sresource "k8s.io/apimachinery/pkg/api/resource"
)

// A sparse repository omits zero blocks. Hash a canonical stream of block
// checksums including the implicit holes, so the verifier needs neither the
// backup credentials nor the original volume or a large in-cluster block map.
type Proof struct {
	Size      int64
	BlockSize int64
	Digest    string
}

func supportedBlockSize(n int64) bool {
	return n >= 4096 && n <= 64<<20 && n&(n-1) == 0
}

// Longhorn backupstore uses Kubernetes quantities and defaults an omitted
// or zero block size to 2 MiB. Reject fractional bytes and unsupported sizes
// before allocating buffers, both at registration and at recovery.
func RepositoryBlockSize(parameters map[string]string) (int64, error) {
	const defaultSize = 2 << 20
	raw := parameters["backup-block-size"]
	if raw == "" {
		return defaultSize, nil
	}
	size, err := k8sresource.ParseQuantity(raw)
	if err == nil {
		if size.IsZero() {
			return defaultSize, nil
		}
		if n := size.Value(); supportedBlockSize(n) && size.CmpInt64(n) == 0 {
			return n, nil
		}
	}
	return 0, errors.New("unsupported Longhorn repository block size")
}

func (p Proof) valid() bool {
	return p.Size > 0 && supportedBlockSize(p.BlockSize) &&
		p.Size%p.BlockSize == 0 && p.Size/p.BlockSize <= 4<<20
}

func ExpectedProof(config []byte, size int64) (Proof, error) {
	var m struct {
		Parameters map[string]string
		Blocks     []struct {
			Offset        int64
			BlockChecksum string
		}
	}
	if err := json.Unmarshal(config, &m); err != nil {
		return Proof{}, err
	}
	n, err := RepositoryBlockSize(m.Parameters)
	p := Proof{Size: size, BlockSize: n}
	if err != nil || !p.valid() || len(m.Blocks) == 0 {
		return Proof{}, errors.New("unsupported recovery geometry")
	}
	zero := sha512.Sum512(make([]byte, n))
	root := sha256.New()
	i := 0
	for offset := int64(0); offset < size; offset += n {
		if i < len(m.Blocks) && m.Blocks[i].Offset == offset {
			b, err := hex.DecodeString(m.Blocks[i].BlockChecksum)
			if err != nil || len(b) != 32 {
				return Proof{}, errors.New("invalid recovery block checksum")
			}
			root.Write(b)
			i++
		} else {
			root.Write(zero[:32])
		}
	}
	if i != len(m.Blocks) {
		return Proof{}, errors.New("invalid backup block order or range")
	}
	p.Digest = hex.EncodeToString(root.Sum(nil))
	return p, nil
}

func (p Proof) Verify(device io.Reader) error {
	if !p.valid() || len(p.Digest) != 64 {
		return errors.New("invalid block proof")
	}
	root := sha256.New()
	buf := make([]byte, p.BlockSize)
	for i := int64(0); i < p.Size; i += p.BlockSize {
		if _, err := io.ReadFull(device, buf); err != nil {
			return fmt.Errorf("incomplete restored device: %w", err)
		}
		h := sha512.Sum512(buf)
		root.Write(h[:32])
	}
	if n, err := device.Read(buf[:1]); n != 0 || err != io.EOF {
		return errors.New("restored device has unexpected size")
	}
	if hex.EncodeToString(root.Sum(nil)) != p.Digest {
		return errors.New("restored device content differs from the remote block map")
	}
	return nil
}

// VerifyDevice is the only entry point in the isolated, network-denied Job.
// Never mount a filesystem, run service code, or accept a caller-supplied path.
func VerifyDevice(args []string) error {
	if len(args) != 3 {
		return errors.New("expected device size, block size and digest")
	}
	size, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil {
		return err
	}
	block, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		return err
	}
	f, err := os.Open("/dev/restore")
	if err != nil {
		return err
	}
	defer f.Close()
	return (Proof{size, block, args[2]}).Verify(f)
}
