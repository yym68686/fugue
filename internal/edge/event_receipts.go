package edge

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"fugue/internal/edgetransfer"
)

// Only metadata is recorded. A crash between
// authorizing a POST and its terminal receipt leaves an unresolved record,
// never authority to resend the POST or infer a successful delivery.
type eventUsage = edgetransfer.Receipt

// A generation appends one checksummed JSON line per batch. An incomplete
// tail is never acknowledged. Start a fresh segment on restart or I/O
// uncertainty. The receiver deduplicates each transaction independently.
const segmentLimit = 8 << 20

// Limit unacknowledged metadata. Reserve the last quarter for in-flight
// transactions after new admissions stop. Never overwrite uncertain rows.
const journalLimit = 256 << 20

type commitGroup struct {
	records []eventUsage
	done    chan struct{}
	err     error
}

type usageJournal struct {
	queued    sync.Mutex
	writing   sync.Mutex
	pending   *commitGroup
	used      int64
	review    bool
	dir, path string
	mu        sync.Mutex
}

func (p *eventPlane) usage(st *eventStream, token, phase string, up, down int64) eventUsage {
	st.sequence++
	// Keep the raw observation on the stream. The transfer protocol uses
	// zero for an unknown status and accounts for bytes independently.
	status := st.status
	if status > 599 {
		status = 0
	}
	return eventUsage{Sequence: st.sequence, Transaction: token, Node: p.service.Config.EdgeID, Tenant: st.pool.route.TenantID,
		App: st.pool.route.AppID, Release: st.pool.route.Upstreams[0].ReleaseID, Generation: st.pool.route.RouteGeneration,
		Endpoint: st.pool.endpoint.UID, Started: st.start.UTC(), Updated: time.Now().UTC(),
		HTTPStatus: status, Phase: phase, RequestForwarded: up, ResponseForwarded: down}
}

func (p *eventPlane) saveUsage(batch []eventUsage) error {
	j := p.receipts
	if j == nil {
		if p.host {
			return errors.New("host receipt directory unavailable")
		}
		return nil
	}
	if len(batch) == 1 && batch[0].Phase == "pending" {
		return j.reserve(batch[0])
	}
	return j.commit(batch)
}

// Queue at most one group behind the current fsync. A stalled disk costs
// one flush per group rather than one per waiter. No grant is visible
// before its own group has synced. Backpressure stays at admission.
func (j *usageJournal) reserve(r eventUsage) error {
	j.queued.Lock()
	if pending := j.pending; pending != nil {
		if len(pending.records) >= edgetransfer.MaxBatch {
			j.queued.Unlock()
			return errors.New("transfer admission group full")
		}
		pending.records = append(pending.records, r)
		j.queued.Unlock()
		<-pending.done
		return pending.err
	}
	group := &commitGroup{records: []eventUsage{r}, done: make(chan struct{})}
	j.pending = group
	j.queued.Unlock()

	j.writing.Lock()
	j.queued.Lock()
	j.pending = nil
	j.queued.Unlock()
	group.err = j.commit(group.records)
	close(group.done)
	j.writing.Unlock()
	return group.err
}

func (j *usageJournal) commit(batch []eventUsage) error {
	raw, err := json.Marshal(batch)
	if err != nil {
		return err
	}
	data := fmt.Appendf(nil, "%s %s\n", eventHash(raw), raw)
	j.mu.Lock()
	defer j.mu.Unlock()
	limit := int64(journalLimit)
	if batch[0].Phase == "pending" {
		limit -= limit / 4
	}
	if j.used+int64(len(data)) > limit {
		return errors.New("transfer journal full")
	}
	if err = j.append(data); err != nil {
		j.path = ""
	}
	return err
}

func (j *usageJournal) append(data []byte) error {
	var f *os.File
	var err error
	if j.path == "" {
		f, err = os.CreateTemp(j.dir, "batch-*.wal")
		if err != nil {
			return err
		}
		j.path = f.Name()
		d, err := os.Open(j.dir)
		if err != nil {
			f.Close()
			return err
		}
		err = d.Sync()
		d.Close()
		if err != nil {
			f.Close()
			return err
		}
	} else {
		f, err = os.OpenFile(j.path, os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			return err
		}
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0600 {
		return errors.New("invalid usage journal")
	}
	n, err := f.Write(data)
	j.used += int64(n)
	if err != nil {
		return err
	}
	if info.Size()+int64(len(data)) >= segmentLimit {
		j.path = ""
	}
	return f.Sync()
}

func (p *eventPlane) setReceipts(dir string) error {
	if !filepath.IsAbs(dir) {
		return errors.New("absolute usage directory required")
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return errors.New("usage outbox must be private")
	}
	j := &usageJournal{dir: dir}
	files, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, file := range files {
		info, err := file.Info()
		if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0600 {
			return errors.New("unexpected file in transfer outbox")
		}
		j.used += info.Size()
		if strings.HasSuffix(file.Name(), ".review") {
			j.review = true
		}
	}
	p.receipts = j
	return nil
}
