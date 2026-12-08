package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"fugue/internal/platformconfig"
	"fugue/internal/store/internal/compilerdnsindex"
)

// CompilerDNSSelectionSummary permits rejecting an irrelevant, expired or
// already newer selection without transferring its replay evidence. It conveys
// no serving authority; the caller still validates each returned receipt.
type CompilerDNSSelectionSummary = compilerdnsindex.Summary

type CompilerInputDNSSelections struct {
	IntentGeneration, PolicyGeneration string
	DNSSelections                      []platformconfig.DNSSelectionObservation
	Omitted                            []CompilerDNSSelectionSummary
}

func (s *Store) rememberCompilerDNSInput(snapshot platformconfig.RuntimeSnapshot, m inputManifest, w *inputChunkWriter) {
	if w.count != m.Count || w.size != m.Size || "sha256:"+hex.EncodeToString(w.hash.Sum(nil)) != m.Digest {
		return
	}
	s.compilerDNSInputs.Remember(compilerdnsindex.Input{
		Manifest: m, Intent: snapshot.IntentGeneration, Policy: snapshot.PolicyGeneration,
		Hashes: w.expected, StoredSizes: w.storedSizes,
	}, w.Capture)
}

// GetPlatformCompilerInputDNSSelections verifies every current database chunk,
// but returns bodies only for the requested observations. The bounded cache
// holds byte positions and hashes, never receipt bodies or validation results.
// Cold/legacy inputs retain the full verified read path.
func (s *Store) GetPlatformCompilerInputDNSSelections(digest string, needed func(CompilerDNSSelectionSummary) bool) (CompilerInputDNSSelections, error) {
	return withTimeoutValue(s, 30*time.Second, func(ctx context.Context) (CompilerInputDNSSelections, error) {
		return s.GetPlatformCompilerInputDNSSelectionsContext(ctx, digest, needed)
	})
}

// GetPlatformCompilerInputDNSSelectionsContext lets an explicitly bounded
// recovery read finish cold verification without restarting an implicit
// deadline for each database phase. The caller's cancellation also covers the
// legacy fallback; no input integrity or dependency checks are skipped.
func (s *Store) GetPlatformCompilerInputDNSSelectionsContext(ctx context.Context, digest string, needed func(CompilerDNSSelectionSummary) bool) (CompilerInputDNSSelections, error) {
	if err := ctx.Err(); err != nil {
		return CompilerInputDNSSelections{}, err
	}
	if !inputDigestPattern.MatchString(digest) {
		return CompilerInputDNSSelections{}, ErrInvalidInput
	}
	{
		tx, finish, err := s.BeginCompilerInputReadLease(ctx)
		if err != nil {
			return CompilerInputDNSSelections{}, err
		}
		defer finish()
		m, err := readInputManifest(ctx, tx, digest)
		if err != nil && !absentInputManifest(err) {
			return CompilerInputDNSSelections{}, err
		}
		if err == nil {
			archiveRouted, routeErr := s.compilerInputArchiveRouted(ctx, tx, m)
			if routeErr != nil {
				return CompilerInputDNSSelections{}, routeErr
			}
			if !archiveRouted {
				if cached := s.compilerDNSInputs.Get(digest); cached != nil && cached.SameRepresentation(m) {
					if m.Format == inputFormatSeparatedV4 {
						out, e := readSeparatedDNSSelections(ctx, tx, m, cached, needed)
						if e == nil {
							return out, nil
						}
						// A representation may have been migrated away and back. A
						// stale physical witness requires a full digest verification.
					} else {
						if m.Format == inputFormatSharedV3 {
							return readSharedDNSSelections(ctx, tx, m, cached, needed)
						}
						return readCompilerDNSSelections(ctx, tx, m, cached, needed)
					}
				}
			}
			// Keep a cold read in the manifest's snapshot too. Ending this
			// transaction and starting a second full read would reopen the
			// collection race specifically on a cache miss.
			snapshot, err := s.readCompilerInputSnapshot(ctx, tx, m, true)
			if err != nil {
				return CompilerInputDNSSelections{}, err
			}
			if m.Format == inputFormatV1 && m.Count <= inputMaxBytes/inputChunkBytes {
				w := &inputChunkWriter{digest: digest, hash: sha256.New(), chunk: make([]byte, 0, m.ChunkSize)}
				if platformconfig.WriteRuntimeSnapshot(w, snapshot) == nil && w.flush() == nil {
					s.rememberCompilerDNSInput(snapshot, m, w)
				}
			}
			return selectCompilerDNSObservations(snapshot, needed), nil
		}
		tx.Rollback()
		finish() // Release the session lease before obtaining another reader.
	}

	snapshot, err := s.GetPlatformCompilerInputContext(ctx, digest)
	if err != nil {
		return CompilerInputDNSSelections{}, err
	}
	return selectCompilerDNSObservations(snapshot, needed), nil
}

func selectCompilerDNSObservations(snapshot platformconfig.RuntimeSnapshot, needed func(CompilerDNSSelectionSummary) bool) CompilerInputDNSSelections {
	out := CompilerInputDNSSelections{IntentGeneration: snapshot.IntentGeneration, PolicyGeneration: snapshot.PolicyGeneration}
	for _, f := range snapshot.DNSSelections {
		summary := compilerdnsindex.Summarize(f)
		if needed == nil || needed(summary) {
			out.DNSSelections = append(out.DNSSelections, f)
		} else {
			out.Omitted = append(out.Omitted, summary)
		}
	}
	return out
}

func compilerDNSSelectiveReadSQL(location string) (string, error) {
	table, err := compilerInputChunksTable(location)
	if err != nil {
		return "", err
	}
	return `SELECT ordinal,chunk_hash,octet_length(data),sha256(data),CASE WHEN ordinal = ANY($2::int[]) THEN data ELSE NULL END FROM ` + table + ` WHERE content_hash=$1 ORDER BY ordinal`, nil
}

func readCompilerDNSSelections(ctx context.Context, db inputQueryer, m inputManifest, c *compilerdnsindex.Entry, needed func(CompilerDNSSelectionSummary) bool) (CompilerInputDNSSelections, error) {
	witness := c.ChunkWitness()
	if witness.HashCount() != m.Count || m.Format == inputFormatCodecV2 && witness.StoredSizeCount() != m.Count {
		return CompilerInputDNSSelections{}, ErrConflict
	}
	intent, policy := c.Generations()
	out := CompilerInputDNSSelections{IntentGeneration: intent, PolicyGeneration: policy}
	selected := make([]bool, m.Count)
	ordinals := []int32{}
	ranges := []compilerdnsindex.Range{}
	for r := range c.Ranges() {
		if needed != nil && !needed(r.Summary) {
			out.Omitted = append(out.Omitted, r.Summary)
			continue
		}
		if r.Offset < 0 || r.Length <= 0 || r.Offset+r.Length > m.Size {
			return CompilerInputDNSSelections{}, ErrConflict
		}
		ranges = append(ranges, r)
		for i := int(r.Offset / int64(m.ChunkSize)); i <= int((r.Offset+r.Length-1)/int64(m.ChunkSize)); i++ {
			if !selected[i] {
				selected[i] = true
				ordinals = append(ordinals, int32(i))
			}
		}
	}
	query, err := compilerDNSSelectiveReadSQL(m.Location)
	if err != nil {
		return CompilerInputDNSSelections{}, err
	}
	rows, err := db.QueryContext(ctx, query, m.Digest, ordinals)
	if err != nil {
		return CompilerInputDNSSelections{}, err
	}
	defer rows.Close()
	chunks := make([][]byte, m.Count)
	count := 0
	for rows.Next() {
		var ordinal, size int
		var declared string
		var actual, raw []byte
		if err := rows.Scan(&ordinal, &declared, &size, &actual, &raw); err != nil {
			return CompilerInputDNSSelections{}, err
		}
		want := m.ChunkSize
		if count == m.Count-1 {
			want = int(m.Size - int64(count)*int64(m.ChunkSize))
		}
		storedWant := want
		if m.Format == inputFormatCodecV2 && count < witness.StoredSizeCount() {
			storedWant = witness.StoredSize(count)
		}
		if count >= m.Count || ordinal != count || size != storedWant {
			return CompilerInputDNSSelections{}, fmt.Errorf("compiler DNS input chunk identity/size/hash differs: %w", ErrConflict)
		}
		expected := witness.Hash(count)
		if !bytes.Equal(actual, expected[:]) || declared != "sha256:"+hex.EncodeToString(expected[:]) {
			return CompilerInputDNSSelections{}, fmt.Errorf("compiler DNS input chunk identity/size/hash differs: %w", ErrConflict)
		}
		if selected[count] {
			h := sha256.Sum256(raw)
			if len(raw) != storedWant || h != expected {
				return CompilerInputDNSSelections{}, ErrConflict
			}
			raw, err = decodeInputChunk(m.Format, raw, want)
			if err != nil {
				return CompilerInputDNSSelections{}, err
			}
			chunks[count] = raw
		} else if raw != nil {
			return CompilerInputDNSSelections{}, ErrConflict
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return CompilerInputDNSSelections{}, err
	}
	if count != m.Count {
		return CompilerInputDNSSelections{}, ErrConflict
	}
	return decodeCompilerDNSRanges(out, m, chunks, ranges)
}

func decodeCompilerDNSRanges(out CompilerInputDNSSelections, m inputManifest, chunks [][]byte, ranges []compilerdnsindex.Range) (CompilerInputDNSSelections, error) {
	// Decode only after *all* selected and unselected bytes have been verified.
	for _, r := range ranges {
		raw := make([]byte, 0, r.Length)
		for offset, end := r.Offset, r.Offset+r.Length; offset < end; {
			ordinal := int(offset / int64(m.ChunkSize))
			start := int(offset % int64(m.ChunkSize))
			n := min(int64(len(chunks[ordinal])-start), end-offset)
			if n <= 0 {
				return CompilerInputDNSSelections{}, ErrConflict
			}
			raw = append(raw, chunks[ordinal][start:start+int(n)]...)
			offset += n
		}
		var f platformconfig.DNSSelectionObservation
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		if decoder.Decode(&f) != nil || decoder.Decode(new(any)) != io.EOF || !compilerdnsindex.Summarize(f).SameSelection(r.Summary) {
			return CompilerInputDNSSelections{}, ErrConflict
		}
		out.DNSSelections = append(out.DNSSelections, f)
	}
	return out, nil
}
