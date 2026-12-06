package observability

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	logSpoolMaxBatch      = 4 << 20
	logSpoolMaxBatches    = 4096
	logSpoolScratch       = ".batch.next"
	logSpoolFrameOverhead = sha256.Size
)

var (
	errLogSpoolFull    = errors.New("node log spool is full")
	errLogSpoolReceipt = errors.New("node log spool receipt does not match its head")
	logSpoolFilename   = regexp.MustCompile(`^([0-9]{20})-([0-9a-f]{32})\.batch$`)
)

// logSpool is a single-writer, bounded batch journal on a dedicated volume.
// A record producer must not advance past a batch until append returns nil.
// A consumer must not acknowledge a batch until its backend confirms delivery.
// Backend acknowledgement can be lost, so replay is deliberately at least once.
type logSpool struct {
	mu     sync.Mutex
	root   *os.Root
	dir    *os.File
	unlock func()
	limit  int64
	bytes  int64
	next   uint64
	batch  []logSpoolBatch
	broken error
}

type logSpoolBatch struct {
	receipt string
	size    int64
}

func openLogSpool(directory string, limit int64) (*logSpool, error) {
	if limit < logSpoolFrameOverhead+2 || limit > 8<<30 {
		return nil, errors.New("invalid node log spool byte budget")
	}
	if err := validateLogCheckpointDirectory(directory); err != nil {
		return nil, err
	}
	info, err := os.Stat(directory)
	if err != nil {
		return nil, err
	}
	if info.Mode().Perm()&0077 != 0 {
		return nil, fmt.Errorf("node log spool requires a private directory, found mode %04o", info.Mode().Perm())
	}
	unlock, err := (&logCheckpoint{directory: directory}).lockCheckpointDirectory()
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		unlock()
		return nil, err
	}
	dir, err := root.Open(".")
	if err != nil {
		_ = root.Close()
		unlock()
		return nil, err
	}
	s := &logSpool{root: root, dir: dir, unlock: unlock, limit: limit, next: 1}
	if err := s.recover(); err != nil {
		_ = s.close()
		return nil, err
	}
	return s, nil
}

func (s *logSpool) recover() error {
	// Read at most one more entry than the maximum allowed batches plus the
	// lock/scratch. A wrongly mounted directory cannot allocate unbounded RAM.
	entries, err := s.dir.ReadDir(logSpoolMaxBatches + 3)
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	if len(entries) > logSpoolMaxBatches+2 {
		return errors.New("node log spool batch count exceeds its bound")
	}
	slices.SortFunc(entries, func(a, b os.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })
	for _, entry := range entries {
		name := entry.Name()
		switch name {
		case ".writer.lock":
			continue
		case logSpoolScratch:
			// A staged file was never admitted. Its source position must still
			// be replayable. Committed frames are never repaired or skipped here.
			if err := s.root.Remove(name); err != nil {
				return err
			}
			continue
		}
		matches := logSpoolFilename.FindStringSubmatch(name)
		if len(matches) != 3 || len(s.batch) >= logSpoolMaxBatches || !entry.Type().IsRegular() {
			return errors.New("invalid node log spool directory contents")
		}
		seq, err := strconv.ParseUint(matches[1], 10, 64)
		if err != nil || seq == 0 || seq == ^uint64(0) || len(s.batch) > 0 && seq != s.next {
			return errors.New("invalid node log spool sequence")
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		n := info.Size()
		if n < logSpoolFrameOverhead+2 || n > logSpoolFrameOverhead+logSpoolMaxBatch || n > s.limit-s.bytes {
			return errors.New("invalid node log spool batch size")
		}
		s.next = seq + 1
		s.bytes += n
		s.batch = append(s.batch, logSpoolBatch{receipt: name, size: n})
	}
	return s.dir.Sync()
}

// append accepts a preprocessed, redacted batch. It commits file and directory
// before acknowledging admission, and never evicts old data to make room.
func (s *logSpool) append(payload []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ready(); err != nil {
		return err
	}
	n := int64(len(payload) + logSpoolFrameOverhead)
	if len(payload) > logSpoolMaxBatch || n > s.limit-s.bytes || len(s.batch) >= logSpoolMaxBatches {
		return errLogSpoolFull
	}
	if !json.Valid(payload) {
		return errors.New("invalid node log spool payload")
	}
	if s.next == ^uint64(0) {
		return errors.New("node log spool sequence exhausted")
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	name := fmt.Sprintf("%020d-%s.batch", s.next, hex.EncodeToString(nonce[:]))
	f, err := s.root.OpenFile(logSpoolScratch, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(payload)
	_, writeErr := f.Write(digest[:])
	if writeErr == nil {
		_, writeErr = f.Write(payload)
	}
	var syncErr error
	if writeErr == nil {
		syncErr = f.Sync()
	}
	if err := errors.Join(writeErr, syncErr, f.Close()); err != nil {
		return errors.Join(err, s.root.Remove(logSpoolScratch))
	}
	if err := s.root.Rename(logSpoolScratch, name); err != nil {
		return errors.Join(err, s.root.Remove(logSpoolScratch))
	}
	if err := s.dir.Sync(); err != nil {
		return s.stop(err)
	}
	s.next++
	s.bytes += n
	s.batch = append(s.batch, logSpoolBatch{receipt: name, size: n})
	return nil
}

// head returns an owned copy. It does not reserve or remove anything. The
// caller serializes backend delivery; the receipt prevents a late ack from
// deleting a different batch, including after the spool became empty.
func (s *logSpool) head() (receipt string, payload []byte, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ready(); err != nil || len(s.batch) == 0 {
		return "", nil, err
	}
	b := s.batch[0]
	f, err := s.root.Open(b.receipt)
	if err != nil {
		return "", nil, s.stop(err)
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, b.size+1))
	if err != nil || int64(len(raw)) != b.size {
		return "", nil, s.stop(errors.New("node log spool batch is unreadable"))
	}
	payload = raw[logSpoolFrameOverhead:]
	digest := sha256.Sum256(payload)
	if !bytes.Equal(raw[:logSpoolFrameOverhead], digest[:]) || !json.Valid(payload) {
		return "", nil, s.stop(errors.New("node log spool batch failed integrity verification"))
	}
	return b.receipt, payload, nil
}

func (s *logSpool) ack(receipt string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ready(); err != nil {
		return err
	}
	if len(s.batch) == 0 || receipt != s.batch[0].receipt {
		return errLogSpoolReceipt
	}
	if err := s.root.Remove(receipt); err != nil {
		return s.stop(err)
	}
	if err := s.dir.Sync(); err != nil {
		return s.stop(err)
	}
	s.bytes -= s.batch[0].size
	s.batch[0] = logSpoolBatch{}
	s.batch = s.batch[1:]
	return nil
}

// deliverOne is called by exactly one drain loop. Locking disk operations
// individually lets the node continue spooling while the backend is slow.
// A failed or cancelled send leaves the exact batch at the head.
func (s *logSpool) deliverOne(ctx context.Context, send func(context.Context, []Event) error) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if send == nil {
		return false, errors.New("node log spool backend is required")
	}
	receipt, payload, err := s.head()
	if err != nil || receipt == "" {
		return false, err
	}
	var events []Event
	if err := json.Unmarshal(payload, &events); err != nil || len(events) == 0 {
		return false, errors.New("node log spool batch has an invalid event payload")
	}
	if err := send(ctx, events); err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := s.ack(receipt); err != nil {
		return false, err
	}
	return true, nil
}

func (p *Pipeline) observeLogSpool(s *logSpool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p.logSpoolPendingBytes.Store(s.bytes)
	p.logSpoolPendingBatches.Store(int64(len(s.batch)))
}

// Open only after acquiring the collector Lease. The new Pod can serve OTLP
// during a rolling rollout without competing for the live spool lock.
func (p *Pipeline) acquireLogSpool() error {
	directory := p.cfg.KubernetesLogSpoolDirectory
	if directory == "" || p.logSpool.Load() != nil {
		return nil
	}
	if err := validateLogCheckpointDirectory(filepath.Dir(directory)); err != nil {
		return err
	}
	if p.cfg.KubernetesLogSpoolDrainOnly {
		// A drain-only receiver must re-open its original journal. Never
		// fabricate an empty journal when its retained storage is missing.
		if err := validateLogCheckpointDirectory(directory); err != nil {
			return err
		}
	} else {
		if err := os.Mkdir(directory, 0700); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
	}
	spool, err := openLogSpool(directory, p.cfg.KubernetesLogSpoolMaxBytes)
	if err != nil {
		return err
	}
	p.observeLogSpool(spool)
	p.logSpool.Store(spool)
	select {
	case p.logSpoolWake <- struct{}{}:
	default:
	}
	return nil
}

func (p *Pipeline) releaseLogSpool() error {
	if spool := p.logSpool.Swap(nil); spool != nil {
		return spool.close()
	}
	return nil
}

func (p *Pipeline) runLogSpoolWriter() {
	defer p.wg.Done()
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	var records []json.RawMessage
	var receipts []*logDeliveryReceipt
	size := 1
	flush := func() {
		if len(records) == 0 {
			return
		}
		spool := p.logSpool.Load()
		payload, err := json.Marshal(records)
		if err == nil && spool == nil {
			err = errors.New("node log spool not acquired")
		}
		if err == nil {
			err = spool.append(payload)
		}
		if err != nil {
			p.logSpoolAppendErrors.Add(1)
			if !errors.Is(err, errLogSpoolFull) {
				p.recordError(fmt.Errorf("persist node log batch: %w", err))
			}
		} else {
			p.logSpoolPersistedLines.Add(uint64(len(records)))
			p.observeLogSpool(spool)
			select {
			case p.logSpoolWake <- struct{}{}:
			default:
			}
		}
		// The spool now protects admitted source data. On failure the
		// checkpoint tracker still requires a replay from the CRI source.
		for _, receipt := range receipts {
			receipt.finish(err == nil)
		}
		records, receipts, size = nil, nil, 1
	}
	for {
		select {
		case <-p.ctx.Done():
			flush()
			return
		case q := <-p.logSpoolQueue:
			p.releaseQueueReservation(q)
			if size+len(q.payload)+1 > logSpoolMaxBatch {
				flush()
			}
			records = append(records, q.payload)
			receipts = append(receipts, q.delivery)
			size += len(q.payload) + 1
			if len(records) >= p.cfg.BatchSize {
				flush()
			}
		case <-tick.C:
			flush()
		}
	}
}

func (p *Pipeline) runLogSpoolDrain() {
	defer p.wg.Done()
	delay := time.Second
	for p.ctx.Err() == nil {
		spool := p.logSpool.Load()
		if spool == nil {
			select {
			case <-p.ctx.Done():
				return
			case <-p.logSpoolWake:
			}
			continue
		}
		var confirmed int
		sent, err := spool.deliverOne(p.ctx, func(_ context.Context, batch []Event) error {
			if !p.exportBatchResult(batch) {
				return errors.New("node log backends did not confirm delivery")
			}
			confirmed = len(batch)
			return nil
		})
		if sent {
			delay = time.Second
			p.logSpoolConfirmedLines.Add(uint64(confirmed))
			p.observeLogSpool(spool)
			continue
		}
		timer := time.NewTimer(delay)
		if err != nil && p.ctx.Err() == nil {
			p.logSpoolDrainErrors.Add(1)
			// More spooling cannot make the unavailable backend healthy.
			// During failure only the retry timer can trigger another send.
			delay = min(30*time.Second, 2*delay)
			select {
			case <-p.ctx.Done():
			case <-timer.C:
			}
		} else {
			select {
			case <-p.ctx.Done():
			case <-p.logSpoolWake:
			case <-timer.C:
			}
		}
		timer.Stop()
	}
}

func (s *logSpool) ready() error {
	if s.root == nil {
		return os.ErrClosed
	}
	return s.broken
}

func (s *logSpool) stop(err error) error {
	s.broken = fmt.Errorf("node log spool needs reopen: %w", err)
	return s.broken
}

func (s *logSpool) close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.root == nil {
		return nil
	}
	err := errors.Join(s.dir.Close(), s.root.Close())
	s.root = nil
	s.unlock()
	return err
}
