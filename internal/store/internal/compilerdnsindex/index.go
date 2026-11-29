// Package compilerdnsindex owns the bounded DNS index of verified compiler inputs.
// An index is a read hint. Store must still verify the current database bytes.
package compilerdnsindex

import (
	"bytes"
	"container/list"
	"crypto/sha256"
	"iter"
	"slices"
	"sync"
	"time"
	"unicode/utf8"

	"fugue/internal/platformconfig"
)

const (
	maxBytes   = 4 << 20
	maxEntries = 8
	maxRanges  = 20000
)

type Manifest struct {
	Digest           string
	Format           string
	Location         string
	Size             int64
	ChunkSize, Count int
	Created          time.Time
}

// Summary permits rejecting an irrelevant, expired or already newer selection
// without transferring its replay evidence. It conveys no serving authority.
type Summary struct {
	NodeID, Hostname, Type    string
	HasSelection, HasEvidence bool
	HasRetainedEvidence       bool
	EvidenceBytes             int
	CapturedAt                time.Time
}

func Summarize(f platformconfig.DNSSelectionObservation) Summary {
	s := Summary{NodeID: f.NodeID, Hostname: f.Hostname, Type: f.Type, HasSelection: f.PhysicalSelection != nil, HasEvidence: len(f.PhysicalEvidence) > 0}
	s.HasRetainedEvidence = len(f.RetainedPhysicalEvidence) > 0
	s.EvidenceBytes = len(f.PhysicalEvidence) + len(f.RetainedPhysicalEvidence)
	if f.PhysicalSelection != nil {
		s.CapturedAt = f.PhysicalSelection.CapturedAt
	}
	return s
}

func (s Summary) SameSelection(other Summary) bool {
	return s.NodeID == other.NodeID && s.Hostname == other.Hostname && s.Type == other.Type && s.HasSelection == other.HasSelection && s.HasEvidence == other.HasEvidence && s.CapturedAt.Equal(other.CapturedAt)
}

type Range struct {
	Summary        Summary
	Offset, Length int64
}

// Capture records offsets during canonical encoding. An overflowing or invalid
// capture is discarded as a whole and the full verified read remains available.
type Capture struct {
	ranges   []Range
	overflow bool
}

func (c Capture) Overflowed() bool { return c.overflow }

func (c *Capture) ObserveRuntimeSnapshotDNSSelection(offset, length int64, f platformconfig.DNSSelectionObservation) {
	if c.overflow {
		return
	}
	if len(c.ranges) >= maxRanges || !utf8.ValidString(f.NodeID) || !utf8.ValidString(f.Hostname) || !utf8.ValidString(f.Type) {
		*c = Capture{overflow: true}
		return
	}
	c.ranges = append(c.ranges, Range{Summary: Summarize(f), Offset: offset, Length: length})
}

type Input struct {
	Manifest         Manifest
	Intent, Policy   string
	Hashes           [][sha256.Size]byte
	StoredSizes      []int
	SharedRecipes    [][]byte
	SharedClosure    [sha256.Size]byte
	SeparatedWitness [sha256.Size]byte
}

// Entry owns a detached immutable copy. Cache hits may share the same Entry
// safely across concurrent readers without copying the entire index.
type Entry struct {
	input  Input
	ranges []Range
	bytes  int
}

func (e *Entry) Manifest() Manifest { return e.input.Manifest }

func (e *Entry) SameRepresentation(m Manifest) bool {
	saved := e.input.Manifest
	return saved.Format == m.Format && saved.Size == m.Size && saved.Count == m.Count && saved.ChunkSize == m.ChunkSize
}

func (e *Entry) Generations() (intent, policy string) { return e.input.Intent, e.input.Policy }
func (e *Entry) RangeCount() int                      { return len(e.ranges) }
func (e *Entry) Ranges() iter.Seq[Range]              { return slices.Values(e.ranges) }

func (e *Entry) ChunkWitness() ChunkWitness {
	return ReadOnlyChunks(e.input.Hashes, e.input.StoredSizes)
}

type ChunkWitness struct {
	hashes      [][sha256.Size]byte
	storedSizes []int
}

// ReadOnlyChunks gives a verifier a view of hashes and sizes for the duration
// of a synchronous read. The owning encoder must hold its buffers steady.
func ReadOnlyChunks(hashes [][sha256.Size]byte, storedSizes []int) ChunkWitness {
	return ChunkWitness{hashes: hashes, storedSizes: storedSizes}
}

func (w ChunkWitness) HashCount() int               { return len(w.hashes) }
func (w ChunkWitness) Hash(i int) [sha256.Size]byte { return w.hashes[i] }
func (w ChunkWitness) StoredSizeCount() int         { return len(w.storedSizes) }
func (w ChunkWitness) StoredSize(i int) int         { return w.storedSizes[i] }

func (e *Entry) MatchesShared(recipes [][]byte, closure [sha256.Size]byte) bool {
	return e.input.SharedClosure == closure && slices.EqualFunc(e.input.SharedRecipes, recipes, bytes.Equal)
}

func (e *Entry) MatchesSeparated(witness [sha256.Size]byte) bool {
	return e.input.SeparatedWitness == witness
}

type Cache struct {
	mu      sync.Mutex
	entries map[string]*list.Element
	lru     list.List
	bytes   int
}

func (c *Cache) Get(digest string) *Entry {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e := c.entries[digest]; e != nil {
		c.lru.MoveToFront(e)
		return e.Value.(*Entry)
	}
	return nil
}

func (c *Cache) Remember(input Input, capture Capture) {
	if capture.overflow || !utf8.ValidString(input.Intent) || !utf8.ValidString(input.Policy) {
		return
	}
	size := 512 + len(input.Intent) + len(input.Policy) + sha256.Size*len(input.Hashes) + 8*len(input.StoredSizes)
	for _, recipe := range input.SharedRecipes {
		size += len(recipe) + 24
	}
	for _, r := range capture.ranges {
		size += 256 + len(r.Summary.NodeID) + len(r.Summary.Hostname) + len(r.Summary.Type)
	}
	if size > maxBytes {
		return
	}
	input.Hashes = slices.Clone(input.Hashes)
	input.StoredSizes = slices.Clone(input.StoredSizes)
	input.SharedRecipes = slices.Clone(input.SharedRecipes)
	for i := range input.SharedRecipes {
		input.SharedRecipes[i] = bytes.Clone(input.SharedRecipes[i])
	}
	v := &Entry{input: input, ranges: slices.Clone(capture.ranges), bytes: size}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = make(map[string]*list.Element)
	}
	if e := c.entries[input.Manifest.Digest]; e != nil {
		c.remove(e)
	}
	for len(c.entries) >= maxEntries || c.bytes+v.bytes > maxBytes {
		c.remove(c.lru.Back())
	}
	c.entries[input.Manifest.Digest] = c.lru.PushFront(v)
	c.bytes += v.bytes
}

func (c *Cache) remove(e *list.Element) {
	old := e.Value.(*Entry)
	delete(c.entries, old.input.Manifest.Digest)
	c.bytes -= old.bytes
	c.lru.Remove(e)
}
