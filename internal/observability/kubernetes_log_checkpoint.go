package observability

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/bits"
	"sort"
	"time"

	"fugue/internal/kubelease"
	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	coordinationclient "k8s.io/client-go/kubernetes/typed/coordination/v1"
)

const (
	logCheckpointAnnotation                   = "fugue.pro/log-checkpoint"
	logCheckpointPointerAnnotation            = "fugue.pro/log-checkpoint-pointer"
	logCheckpointReceiverNodeAnnotation       = "fugue.pro/log-receiver-node-uid"
	logCheckpointLimit                        = 240 << 10 // Below the Kubernetes annotation total limit.
	logCheckpointMaximumDiskBytes             = logCheckpointLimit + (64 << 10)
	logCheckpointSources                      = 2048
	logCheckpointFilterBytes                  = 8192
	logCheckpointLeaseSeconds           int32 = 60
)

var errLogCheckpointOwnership = errors.New("log checkpoint ownership lost")

// The Lease fences the writer and selects the last committed checkpoint in
// one resourceVersion-CAS update. A paused predecessor cannot overwrite a successor.
// Values contain only inclusive source positions and hashed boundary witnesses.
// Source identities are hashed; no log text, attributes or credentials are stored.
type logCheckpointState struct {
	Version int                              `json:"v"`
	Sources map[string]logCheckpointPosition `json:"s"`
	// The version boundary makes new delegated ownership unreadable
	// to older binaries that would otherwise resume cluster-wide collection.
	Cohorts  map[string]logCheckpointCohort `json:"cohorts,omitempty"`
	Receiver *logCheckpointCohort           `json:"receiver,omitempty"`
	// Compacted sources share an inclusive lower bound, never a newer lookback.
	// This trades duplicate replay and boundary proof for bounded storage, not
	// unread coverage. Missing witnesses are reported as unproven on recovery.
	ReplayFloor  int64  `json:"f,omitempty"`
	ReplayFilter []byte `json:"m,omitempty"`
}

type logCheckpointPosition struct {
	Time     int64          `json:"t"`
	Drained  int64          `json:"d,omitempty"`
	Visited  int64          `json:"v"`
	Complete bool           `json:"c,omitempty"`
	Unproven bool           `json:"u,omitempty"`
	Boundary map[string]int `json:"b,omitempty"`
	// The exporter or durable spool acknowledged all occurrences at Time.
	// Without that acknowledgement the hashes only prove retention.
	// Older readers ignore this flag and safely replay the boundary.
	Delivered bool `json:"a,omitempty"`
}

type logCheckpoint struct {
	client          coordinationclient.LeaseInterface
	name, holder    string
	directory       string
	lease           *coordinationv1.Lease
	acquired        bool
	writeLease      bool // Volume-backed rollback floor: reads versioned disk state, writes legacy only when safe.
	requireReceiver bool // Dedicated node collector may never assume incumbent authority.
	nodeName        string
	namespaceScope  string
	labelSelector   string
	nodes           checkpointSeedNodeReader
	// Maximum interval until the pre-read checkpoint CAS, including its
	// API request budget. Zero retains the unconditional acquire renewal.
	preReadBudget time.Duration
	// Successful same-pointer saves that needed neither a pointer CAS nor
	// renewal. Only the collector goroutine reads or changes this value.
	unchangedDiskSaves uint64
}

func newLogCheckpoint(client coordinationclient.LeaseInterface, namespace, name string) (*logCheckpoint, error) {
	if len(validation.IsDNS1123Label(namespace)) != 0 || namespace == "" ||
		len(validation.IsDNS1123Subdomain(name)) != 0 || name == "" {
		return nil, errors.New("log checkpoint namespace/name is invalid")
	}
	var token [16]byte
	if _, err := rand.Read(token[:]); err != nil {
		return nil, err
	}
	return &logCheckpoint{client: client, name: name, holder: hex.EncodeToString(token[:])}, nil
}

func logCheckpointKey(identity string) string {
	hash := sha256.Sum256([]byte(identity))
	return base64.RawURLEncoding.EncodeToString(hash[:])
}

func decodeLogCheckpoint(raw string) (logCheckpointState, error) {
	var state logCheckpointState
	if len(raw) > logCheckpointMaximumDiskBytes || json.Unmarshal([]byte(raw), &state) != nil ||
		len(raw) > state.byteLimit() || !state.validCohortFormat() || state.Sources == nil || len(state.Sources) > logCheckpointSources || state.ReplayFloor < 0 || state.ReplayFloor > 0 && len(state.ReplayFilter) != logCheckpointFilterBytes || state.ReplayFloor == 0 && len(state.ReplayFilter) != 0 {
		return state, errors.New("log checkpoint schema or bound is invalid")
	}
	for key, value := range state.Sources {
		hash, err := base64.RawURLEncoding.DecodeString(key)
		if err != nil || len(hash) != sha256.Size || value.Time <= 0 || value.Drained < 0 || value.Visited <= 0 {
			return state, errors.New("log checkpoint source position is invalid")
		}
		if value.Delivered && (value.Unproven || len(value.Boundary) == 0) {
			return state, errors.New("log checkpoint acknowledgement lacks a proven boundary")
		}
		for hash, count := range value.Boundary {
			raw, err := base64.RawURLEncoding.DecodeString(hash)
			if err != nil || len(raw) != sha256.Size || count <= 0 {
				return state, errors.New("log checkpoint boundary is invalid")
			}
		}
	}
	return state, nil
}

func (s logCheckpointState) byteLimit() int {
	if logCohortFormat(s.Version) == "" {
		return logCheckpointLimit
	}
	// Budget the cursor independently of authority. If each new cohort
	// spent a shared spare byte budget, an earlier collector could grow
	// its progress into that budget and block the next exact handoff.
	baseline := logCheckpointState{Version: 1, Sources: map[string]logCheckpointPosition{}}
	base, _ := json.Marshal(baseline)
	baseline.Version, baseline.Cohorts, baseline.Receiver = s.Version, s.Cohorts, s.Receiver
	metadata, _ := json.Marshal(baseline)
	return min(logCheckpointLimit+len(metadata)-len(base), logCheckpointMaximumDiskBytes)
}

// A contender waits without reading logs. Invalid or missing state on an
// existing Lease fails closed; a storage failure must never reset to five minutes.
func (s *logCheckpoint) acquire(ctx context.Context, now time.Time) (logCheckpointState, bool, error) {
	return s.acquireWithRenewal(ctx, now, false)
}

func (s *logCheckpoint) acquireWithRenewal(ctx context.Context, now time.Time, renewNow bool) (logCheckpointState, bool, error) {
	unlock, err := s.lockCheckpointDirectory()
	if err != nil {
		return logCheckpointState{}, false, err
	}
	defer unlock()
	state := logCheckpointState{Version: 1, Sources: map[string]logCheckpointPosition{}}
	current, err := s.client.Get(ctx, s.name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		if s.acquired {
			return state, false, errLogCheckpointOwnership
		}
		// An externalized checkpoint cannot be reinitialized from an empty
		// Lease. Require a reviewed predecessor even on first enrollment.
		if s.directory != "" {
			return state, false, fmt.Errorf("log checkpoint migration requires the existing ownership Lease: %w", err)
		}
		raw, _ := json.Marshal(state)
		current = &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: s.name, Annotations: map[string]string{logCheckpointAnnotation: string(raw)}}}
		s.renew(current, now)
		created, createErr := s.client.Create(ctx, current, metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(createErr) {
			return state, false, nil
		}
		if createErr != nil {
			return state, false, createErr
		}
		s.lease, s.acquired = created, true
		return state, true, nil
	}
	if err != nil {
		return state, false, err
	}
	if current.Annotations[logCheckpointSeedOriginAnnotation] != "" || current.Annotations[logCheckpointSeedPointerAnnotation] != "" ||
		current.Annotations[logCheckpointCohortCancelled] != "" {
		// The receiver's seed is progress, not source ownership. Until a
		// separate activation consumes that reservation, no reads may start.
		if s.acquired {
			return state, false, errLogCheckpointOwnership
		}
		return state, false, nil
	}
	holder := ""
	if current.Spec.HolderIdentity != nil {
		holder = *current.Spec.HolderIdentity
	}
	if s.acquired && (s.lease == nil || current.UID != s.lease.UID || holder != s.holder) {
		return state, false, errLogCheckpointOwnership
	}
	if s.requireReceiver && !s.acquired && current.DeletionTimestamp == nil &&
		current.Spec.HolderIdentity != nil && holder == "" &&
		current.Spec == (coordinationv1.LeaseSpec{HolderIdentity: current.Spec.HolderIdentity}) &&
		len(current.Annotations) == 1 && current.Annotations[logCheckpointReceiverNodeAnnotation] != "" {
		// The release lane prestages a dedicated Lease before handing over
		// any progress. This is standby, not an empty cursor to initialize.
		return state, false, nil
	}
	state, err = s.readCommittedCheckpoint(current)
	if err != nil {
		return state, false, err
	}
	if err := s.verifyCohortCheckpoint(ctx, current, state); err != nil {
		return state, false, errors.Join(errLogCheckpointOwnership, err)
	}
	if holder != s.holder {
		if holder != "" && !kubelease.Expired(*current, now) {
			return state, false, nil
		}
	}
	if !renewNow && s.acquired && s.lease != nil && s.lease.UID == current.UID && holder == s.holder &&
		s.preReadBudget > 0 && !kubelease.Expired(*current, now.Add(s.preReadBudget)) {
		// Discovery does not open log streams. Its pre-read checkpoint save
		// renews with a resourceVersion CAS before any read. Renew here only
		// when the current lease cannot cover discovery and that save.
		s.lease = current
		return state, true, nil
	}
	s.renew(current, now)
	updated, err := s.client.Update(ctx, current, metav1.UpdateOptions{})
	if apierrors.IsNotFound(err) && s.acquired {
		return state, false, errLogCheckpointOwnership
	}
	if apierrors.IsConflict(err) {
		if s.acquired {
			// A lost renewal CAS does not prove the holder changed, but
			// must not hide an expired last confirmed renewal.
			return state, false, err
		}
		return state, false, nil
	}
	if err != nil {
		return state, false, err
	}
	s.lease, s.acquired = updated, true
	return state, true, nil
}

func (s *logCheckpoint) renew(lease *coordinationv1.Lease, now time.Time) {
	holder, duration, at := s.holder, logCheckpointLeaseSeconds, metav1.NewMicroTime(now.UTC())
	lease.Spec.HolderIdentity, lease.Spec.LeaseDurationSeconds, lease.Spec.RenewTime = &holder, &duration, &at
}

func (s *logCheckpoint) lastRenewalExpired(now time.Time) bool {
	return s.lease != nil && kubelease.Expired(*s.lease, now)
}

func (s *logCheckpoint) save(ctx context.Context, state logCheckpointState, now time.Time, release bool) error {
	if s.lease == nil || s.lastRenewalExpired(now) {
		return errLogCheckpointOwnership
	}
	if logCohortFormat(state.Version) != "" && (s.directory == "" || s.writeLease) {
		return errors.New("cannot save log cohort authority outside the versioned disk checkpoint")
	}
	raw, err := json.Marshal(state)
	if err != nil {
		return err
	}
	if _, err = decodeLogCheckpoint(string(raw)); err != nil {
		return err
	}
	current := s.lease.DeepCopy()
	if s.directory != "" {
		unlock, lockErr := s.lockCheckpointDirectory()
		if lockErr != nil {
			return lockErr
		}
		defer unlock()
		// Validate our CAS base while holding the same disk lock as other
		// writers, before touching either disk slot. A fenced predecessor
		// must not overwrite a slot that is now committed by its successor.
		live, getErr := s.client.Get(ctx, s.name, metav1.GetOptions{})
		if getErr != nil {
			return getErr
		}
		if live.UID != current.UID || live.ResourceVersion != current.ResourceVersion {
			return errLogCheckpointOwnership
		}
		if logCohortFormat(state.Version) != "" || live.Annotations[logCheckpointCohortAnnotation] != "" {
			committed, err := s.readCommittedCheckpoint(live)
			if err != nil {
				return err
			}
			if !state.sameCohortAuthority(committed) {
				return errLogCheckpointOwnership
			}
			if err := s.verifyCohortCheckpoint(ctx, live, committed); err != nil {
				return errors.Join(errLogCheckpointOwnership, err)
			}
		}
		if s.writeLease {
			// Use the same lock and resourceVersion fence to hand off from
			// the selected disk slot. The old pointer remains authoritative
			// until the API accepts the complete lease-format checkpoint.
			current.Annotations[logCheckpointAnnotation] = string(raw)
			delete(current.Annotations, logCheckpointPointerAnnotation)
		} else {
			pointer, writeErr := s.stageDiskCheckpoint(current, raw)
			if writeErr != nil {
				return writeErr
			}
			if !release && pointer == live.Annotations[logCheckpointPointerAnnotation] &&
				live.Spec.HolderIdentity != nil && *live.Spec.HolderIdentity == s.holder &&
				s.preReadBudget > 0 && !kubelease.Expired(*live, now.Add(s.preReadBudget)) {
				// The locked read already verified the latest revision,
				// ownership, and the bytes at the committed pointer. Do not
				// rewrite an identical Lease while its authority covers the
				// next bounded cycle. A due renewal or release still uses CAS.
				s.unchangedDiskSaves++
				return nil
			}
			current.Annotations[logCheckpointPointerAnnotation] = pointer
			delete(current.Annotations, logCheckpointAnnotation)
		}
	} else {
		if current.Annotations[logCheckpointPointerAnnotation] != "" {
			return errors.New("refusing to overwrite external log checkpoint without its directory")
		}
		current.Annotations[logCheckpointAnnotation] = string(raw)
	}
	s.renew(current, now)
	if release {
		empty := ""
		current.Spec.HolderIdentity = &empty
	}
	updated, err := s.client.Update(ctx, current, metav1.UpdateOptions{})
	if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
		return errLogCheckpointOwnership
	}
	if err == nil {
		s.lease = updated
	}
	return err
}

// Persisting admission would skip records still in the queue during a restart.
// Pin the inclusive frontier behind every pending or failed export. Boundaries
// intentionally replay after recovery: delivery is at least once, never exactly once.
func (c *kubernetesLogCollector) checkpointState() (logCheckpointState, error) {
	floors := c.deliveries.floors()
	state := logCheckpointState{Version: 1, Sources: map[string]logCheckpointPosition{}, ReplayFloor: c.replayFloor, ReplayFilter: append([]byte(nil), c.replayFilter...)}
	if logCohortFormat(c.cohortVersion) != "" {
		state.Version, state.Cohorts, state.Receiver = c.cohortVersion, c.cohorts, c.cohortReceiver
	}
	c.cursorsMu.Lock()
	defer c.cursorsMu.Unlock()
	for identity, cur := range c.cursors {
		at, drained := cur.Time, cur.DrainedThrough
		floor := floors[identity]
		if !floor.IsZero() {
			at = earlierLogTime(at, floor)
			drained = time.Time{}
		}
		var drainedNanos int64
		if !drained.IsZero() {
			drainedNanos = drained.UnixNano()
		}
		position := logCheckpointPosition{Time: at.UnixNano(), Drained: drainedNanos, Visited: cur.Visited.Unix(), Complete: cur.Complete && floor.IsZero(), Unproven: cur.RecoveryUnproven}
		if at.Equal(cur.Time) {
			boundary := cur.Boundary
			// Discovery can save a restored position before its first read.
			// An old witness alone must never become an acknowledgement.
			if logBoundaryMissing(cur.RecoveryBoundary, boundary) {
				boundary = cur.RecoveryBoundary
			} else if c.deliveries != nil && floor.IsZero() && !position.Unproven {
				position.Delivered = len(boundary) > 0
			}
			position.Boundary = map[string]int{}
			for hash, count := range boundary {
				position.Boundary[base64.RawURLEncoding.EncodeToString(hash[:])] = count
			}
		}
		state.Sources[logCheckpointKey(identity)] = position
	}
	// A discovery/cache TTL is not a delivery acknowledgement. Keep undiscovered
	// positions, or conservatively fold them into a shared inclusive replay floor.
	for key, position := range c.restored {
		if _, exists := state.Sources[key]; !exists {
			state.Sources[key] = position
		}
	}
	return compactLogCheckpoint(state)
}

// Bound both source count and actual JSON bytes. Old exact positions can be
// replaced with their minimum timestamp and a fixed membership filter: matching
// sources replay from at or before their unread frontier. False positives only
// add replay. No compacted source is silently reset to now-5m.
// One linear serialization plus a sort avoids repeatedly encoding the full map.
func compactLogCheckpoint(state logCheckpointState) (logCheckpointState, error) {
	type entry struct {
		key      string
		position logCheckpointPosition
		size     int
	}
	entries := make([]entry, 0, len(state.Sources))
	raw, err := json.Marshal(state)
	if err != nil {
		return state, err
	}
	size := len(raw)
	limit := state.byteLimit()
	if len(state.Sources) <= logCheckpointSources && size <= limit {
		return state, nil
	}
	for key, position := range state.Sources {
		encoded, err := json.Marshal(position)
		if err != nil {
			return state, err
		}
		entries = append(entries, entry{key, position, len(key) + len(encoded) + 4})
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].position.Complete != entries[j].position.Complete {
			return entries[i].position.Complete
		}
		if entries[i].position.Visited != entries[j].position.Visited {
			return entries[i].position.Visited < entries[j].position.Visited
		}
		return entries[i].key < entries[j].key
	})
	// Reserve for the optional fixed membership filter, floor and separator.
	// A false positive causes extra replay; a negative can never hide a compacted
	// identity. This avoids relying on clocks to distinguish new sources.
	reserve := 32
	if len(state.ReplayFilter) == 0 {
		reserve += base64.StdEncoding.EncodedLen(logCheckpointFilterBytes) + 8
	}
	for _, entry := range entries {
		if len(state.Sources) <= logCheckpointSources && size <= limit-reserve {
			break
		}
		if !entry.position.Complete {
			state.ReplayFloor = earlierCheckpointNanos(state.ReplayFloor, entry.position.Time)
			if len(state.ReplayFilter) == 0 {
				state.ReplayFilter = make([]byte, logCheckpointFilterBytes)
			}
			logCheckpointMembership(state.ReplayFilter, entry.key, true)
		}
		delete(state.Sources, entry.key)
		size -= entry.size
	}
	raw, err = json.Marshal(state)
	if err != nil {
		return state, err
	}
	if _, err = decodeLogCheckpoint(string(raw)); err != nil {
		return state, err
	}
	return state, nil
}

func earlierCheckpointNanos(a, b int64) int64 {
	if a == 0 || b > 0 && b < a {
		return b
	}
	return a
}

func logCheckpointMembership(filter []byte, key string, add bool) bool {
	raw, err := base64.RawURLEncoding.DecodeString(key)
	if err != nil || len(raw) != sha256.Size || len(filter) != logCheckpointFilterBytes {
		return true
	}
	present := true
	for i := 0; i < 8; i += 2 {
		bit := binary.LittleEndian.Uint16(raw[i : i+2])
		mask := byte(1 << (bit % 8))
		present = present && filter[int(bit)/8]&mask != 0
		if add {
			filter[int(bit)/8] |= mask
		}
	}
	return present
}

func (c *kubernetesLogCollector) restoreCursor(identity string, now time.Time) kubernetesLogCursor {
	cur := kubernetesLogCursor{Time: now.Add(-5 * time.Minute), Boundary: map[[32]byte]int{}, FirstObserved: now}
	if c.replayFloor > 0 && logCheckpointMembership(c.replayFilter, logCheckpointKey(identity), false) {
		cur.Time = earlierLogTime(cur.Time, time.Unix(0, c.replayFloor).UTC())
		cur.RecoveringRotation, cur.RecoveryUnproven = true, true
	}
	if position, ok := c.restored[logCheckpointKey(identity)]; ok {
		cur.Time = time.Unix(0, position.Time).UTC()
		cur.Complete = position.Complete
		if position.Drained > 0 {
			cur.DrainedThrough = time.Unix(0, position.Drained).UTC()
		}
		cur.RecoveryBoundary = map[[32]byte]int{}
		for hash, count := range position.Boundary {
			raw, _ := base64.RawURLEncoding.DecodeString(hash)
			cur.RecoveryBoundary[[32]byte(raw)] = count
		}
		cur.RecoveryUnproven = position.Unproven || len(cur.RecoveryBoundary) == 0
		if position.Delivered && !cur.RecoveryUnproven {
			// The retention witness must not change as newly seen records at
			// this timestamp extend the in-memory occurrence counts.
			cur.Boundary = maps.Clone(cur.RecoveryBoundary)
		}
		// The current-file API cannot prove that the inclusive frontier survived
		// rotation while this collector was absent. Inspect retained files first.
		cur.RecoveringRotation = true
		delete(c.restored, logCheckpointKey(identity))
	}
	return cur
}

func (c *kubernetesLogCollector) retryFailedDelivery(identity string, cur *kubernetesLogCursor) {
	if at := c.deliveries.takeFailure(identity); !at.IsZero() {
		cur.Time = earlierLogTime(cur.Time, at)
		cur.Boundary = map[[32]byte]int{}
		cur.RecoveryBoundary = nil
		cur.RecoveryUnproven = true
		cur.Complete, cur.RecoveringRotation = false, true
		cur.DrainedThrough, cur.NextAttempt = time.Time{}, time.Time{}
		cur.PendingAt = cur.Time
	}
}

func (c *kubernetesLogCollector) saveCheckpoint(ctx context.Context, release bool) error {
	state, err := c.checkpointState()
	if err != nil {
		return err
	}
	c.checkpointMu.Lock()
	defer c.checkpointMu.Unlock()
	if c.leaseSuspended {
		return errLogCheckpointOwnership
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, logCheckpointAPIBudget)
	defer cancel()
	if err := c.checkpoint.save(ctx, state, c.logNow(), release); err != nil {
		return fmt.Errorf("save Kubernetes log checkpoint: %w", err)
	}
	c.pipeline.kubernetesLogUnchangedDiskSaves.Store(c.checkpoint.unchangedDiskSaves)
	// Adopt the bounded durable representation only after the CAS succeeds.
	// Inactive sources with no pending/failed export may leave the identity
	// cache: their exact hashed position or the conservative floor survives.
	savedSources := len(state.Sources)
	raw, _ := json.Marshal(state)
	membershipBits := 0
	for _, value := range state.ReplayFilter {
		membershipBits += bits.OnesCount8(value)
	}
	c.cursorsMu.Lock()
	c.restored = state.Sources
	for key, cur := range c.cursors {
		if c.logNow().Sub(cur.Visited) > time.Hour && c.deliveries.sourceDelivered(key) {
			delete(c.cursors, key)
			continue
		}
		delete(c.restored, logCheckpointKey(key))
	}
	c.replayFloor = state.ReplayFloor
	c.replayFilter = state.ReplayFilter
	c.cursorsMu.Unlock()
	c.pipeline.sourceObservationMu.Lock()
	c.pipeline.sourceCheckpoint.Sources = savedSources
	c.pipeline.sourceCheckpoint.SerializedBytes = len(raw)
	c.pipeline.sourceCheckpoint.MembershipBits = membershipBits
	c.pipeline.sourceCheckpoint.ReplayFloor = time.Time{}
	if state.ReplayFloor > 0 {
		c.pipeline.sourceCheckpoint.ReplayFloor = time.Unix(0, state.ReplayFloor).UTC()
	}
	c.pipeline.sourceObservationMu.Unlock()
	return nil
}
