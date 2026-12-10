package inputarchive

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"fugue/internal/testkit"
	"io"
	"strings"
	"sync"
	"testing"
)

type memoryObjects struct {
	mu      sync.Mutex
	values  map[string][]byte
	corrupt bool
}

type failedSource struct{ cause error }

func (r failedSource) Read([]byte) (int, error) { return 0, r.cause }

func TestCopyShortSourcePreservesCauseAndSafePosition(t *testing.T) {
	cause := errors.New("synthetic private source diagnostic")
	const segment = 64 << 10
	data := bytes.Repeat([]byte("x"), 2*segment)
	planned := Manifest{Format: Format, Digest: digestRepeated([]byte("x"), int64(len(data))), RawBytes: int64(len(data)), SegmentBytes: segment, Prefix: "archive/source-failure"}
	objects := &memoryObjects{}
	var receipts int
	_, err := Copy(t.Context(), objects, io.MultiReader(bytes.NewReader(data[:segment+7]), failedSource{cause}), planned, func(Segment) error { receipts++; return nil })
	ordinal, received, found := SourceReadFailure(err)
	testkit.Require(t, !(!found || ordinal != 1 || received != 7 || !errors.Is(err, ErrIntegrity) || !errors.Is(err, cause) || receipts != 1 || len(objects.values) != 1), "source cause/position or fail-closed behavior changed", ordinal, received, found, receipts, err)
	testkit.Require(t, !strings.Contains(err.Error(), "private"), "source error message exposed its private cause")
}

func (m *memoryObjects) Put(_ context.Context, key string, b []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.values == nil {
		m.values = map[string][]byte{}
	}
	if _, ok := m.values[key]; ok {
		return errors.New("already exists")
	}
	m.values[key] = append([]byte(nil), b...)
	return nil
}
func (m *memoryObjects) Get(_ context.Context, key string) (io.ReadCloser, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.values[key]
	if !ok {
		return nil, errors.New("not found")
	}
	b = append([]byte(nil), b...)
	if m.corrupt && len(b) > 0 {
		b[len(b)-1] ^= 1
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

type repeated struct {
	pattern []byte
	left    int64
	offset  int
}

func (r *repeated) Read(p []byte) (int, error) {
	if r.left == 0 {
		return 0, io.EOF
	}
	n := int(min(int64(len(p)), r.left))
	for i := 0; i < n; i++ {
		p[i] = r.pattern[(r.offset+i)%len(r.pattern)]
	}
	r.offset = (r.offset + n) % len(r.pattern)
	r.left -= int64(n)
	return n, nil
}

func digestRepeated(pattern []byte, n int64) string {
	h := sha256.New()
	_, _ = io.CopyN(h, &repeated{pattern: pattern, left: n}, n)
	return "sha256:" + hex.EncodeToString(h.Sum(nil))
}

func TestCopyAndReadStreamsBeyondLegacyLimit(t *testing.T) {
	const size = int64(128<<20) + 37
	pattern := []byte("stable compiler input bytes\n")
	planned := Manifest{Format: Format, Digest: digestRepeated(pattern, size), RawBytes: size, SegmentBytes: 1 << 20, Prefix: "compiler-input-archive/test-run"}
	objects := &memoryObjects{}
	checkpoints := map[int]Segment{}
	got, err := Copy(context.Background(), objects, &repeated{pattern: pattern, left: size}, planned, func(s Segment) error {
		if prior, ok := checkpoints[s.Ordinal]; ok && prior != s {
			return ErrIntegrity
		}
		checkpoints[s.Ordinal] = s
		return nil
	})
	testkit.NoErr(t, err)
	testkit.NoErr(t, got.Validate())
	testkit.Requiref(t, int64(len(checkpoints)) == (size+int64(planned.SegmentBytes)-1)/int64(planned.SegmentBytes), "checkpoint count=%d", len(checkpoints))
	r, err := Open(context.Background(), objects, got)
	testkit.NoErr(t, err)
	count, err := io.Copy(io.Discard, r)
	testkit.Requiref(t, !(err != nil || count != size || !r.Verified()), "stream verify bytes=%d verified=%v err=%v", count, r.Verified(), err)
}

func TestCopyResumesFromFencedCheckpointAndRejectsCorruption(t *testing.T) {
	pattern := []byte("abcdefgh")
	const size = int64(2*(64<<10) + 11)
	planned := Manifest{Format: Format, Digest: digestRepeated(pattern, size), RawBytes: size, SegmentBytes: 64 << 10, Prefix: "archive/resume-unique"}
	objects := &memoryObjects{}
	var receipts []Segment
	stop := errors.New("simulated worker stop")
	_, err := Copy(context.Background(), objects, &repeated{pattern: pattern, left: size}, planned, func(s Segment) error {
		receipts = append(receipts, s)
		if len(receipts) == 1 {
			return stop
		}
		return nil
	})
	testkit.Requiref(t, !(!errors.Is(err, stop) || len(receipts) != 1), "first attempt err=%v receipts=%d", err, len(receipts))
	planned.Segments = append([]Segment(nil), receipts...)
	got, err := Copy(context.Background(), objects, &repeated{pattern: pattern, left: size}, planned, func(s Segment) error { receipts = append(receipts, s); return nil })
	testkit.NoErr(t, err)
	testkit.NoErr(t, Verify(context.Background(), objects, got))
	objects.corrupt = true
	if err = Verify(context.Background(), objects, got); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("corruption not rejected: %v", err)
	}
}

func TestCopyRejectsWrongDigestAndInvalidRoutingMetadata(t *testing.T) {
	objects := &memoryObjects{}
	plan := Manifest{Format: Format, Digest: "sha256:" + fmt.Sprintf("%064d", 0), RawBytes: 3, SegmentBytes: 64 << 10, Prefix: "archive/test"}
	_, err := Copy(context.Background(), objects, bytes.NewBufferString("bad"), plan, func(Segment) error { return nil })
	testkit.Requiref(t, errors.Is(err, ErrIntegrity), "wrong digest accepted: %v", err)
	testkit.Requiref(t, len(objects.values) == 1, "expected orphan candidate object pending DB receipt, got %d", len(objects.values))
	for _, prefix := range []string{"/rooted", "../escape", "a/../b", "a\\b", "a\x00b"} {
		bad := plan
		bad.Digest = digestRepeated([]byte("x"), 3)
		bad.Prefix = prefix
		if _, err = Open(context.Background(), objects, bad); !errors.Is(err, ErrInvalid) {
			t.Fatalf("unsafe prefix %q accepted: %v", prefix, err)
		}
	}
}

func TestRoutingRequiresExplicitOptIn(t *testing.T) {
	t.Setenv("FUGUE_COMPILER_INPUT_ARCHIVE_ROUTING_ENABLED", "")
	if enabled, err := RoutingEnabledFromEnv(); err != nil || enabled {
		t.Fatalf("routing must default off: enabled=%v err=%v", enabled, err)
	}
	t.Setenv("FUGUE_COMPILER_INPUT_ARCHIVE_ROUTING_ENABLED", "true")
	if enabled, err := RoutingEnabledFromEnv(); err != nil || !enabled {
		t.Fatalf("explicit opt-in not honored: enabled=%v err=%v", enabled, err)
	}
	t.Setenv("FUGUE_COMPILER_INPUT_ARCHIVE_ROUTING_ENABLED", "yes")
	if _, err := RoutingEnabledFromEnv(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("invalid opt-in accepted: %v", err)
	}
}
