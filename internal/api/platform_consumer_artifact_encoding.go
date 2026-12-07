package api

import (
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/platformsafety"
)

// Limit concurrent encoders and retained scratch independently. Contended
// requests still receive the original identity representation. Never pool a
// response, authenticated payload, or transport destination.
var signedDNSGzipActive = make(chan struct{}, 2)
var signedDNSGzipIdle = make(chan *gzip.Writer, 2)

// rawContentPlatformArtifact mirrors model.PlatformArtifact field-for-field,
// substituting precomputed deterministic encoding/json bytes for Content so
// read-only immutable artifacts do not re-marshal multi-megabyte JSON trees on
// every response while emitting byte-for-byte identical JSON.
type rawContentPlatformArtifact struct {
	ID                 string                                   `json:"id"`
	ArtifactKind       string                                   `json:"artifact_kind"`
	Scope              model.PlatformArtifactScope              `json:"scope"`
	ScopeKey           string                                   `json:"scope_key"`
	SchemaVersion      string                                   `json:"schema_version"`
	Generation         string                                   `json:"generation"`
	GenerationSequence int64                                    `json:"generation_sequence"`
	Status             string                                   `json:"status"`
	ContentHash        string                                   `json:"content_hash"`
	Content            json.RawMessage                          `json:"content,omitempty"`
	ValidationResults  []model.PlatformArtifactValidationResult `json:"validation_results,omitempty"`
	CompatibilityFloor string                                   `json:"compatibility_floor,omitempty"`
	Metadata           map[string]string                        `json:"metadata,omitempty"`
	CreatedByType      string                                   `json:"created_by_type,omitempty"`
	CreatedByID        string                                   `json:"created_by_id,omitempty"`
	Provenance         model.PlatformArtifactProvenance         `json:"provenance"`
	CreatedAt          time.Time                                `json:"created_at"`
	UpdatedAt          time.Time                                `json:"updated_at"`
}

type rawConsumerArtifactLookup struct {
	Artifact   rawContentPlatformArtifact       `json:"artifact"`
	Assignment model.PlatformConsumerAssignment `json:"assignment"`
	Release    model.PlatformArtifactRelease    `json:"release"`
}

type rawPlatformArtifactResponse struct {
	Artifact rawContentPlatformArtifact `json:"artifact"`
}

func toRawContentPlatformArtifact(a model.PlatformArtifact, raw []byte) rawContentPlatformArtifact {
	return rawContentPlatformArtifact{
		ID:                 a.ID,
		ArtifactKind:       a.ArtifactKind,
		Scope:              a.Scope,
		ScopeKey:           a.ScopeKey,
		SchemaVersion:      a.SchemaVersion,
		Generation:         a.Generation,
		GenerationSequence: a.GenerationSequence,
		Status:             a.Status,
		ContentHash:        a.ContentHash,
		Content:            json.RawMessage(raw),
		ValidationResults:  a.ValidationResults,
		CompatibilityFloor: a.CompatibilityFloor,
		Metadata:           a.Metadata,
		CreatedByType:      a.CreatedByType,
		CreatedByID:        a.CreatedByID,
		Provenance:         a.Provenance,
		CreatedAt:          a.CreatedAt,
		UpdatedAt:          a.UpdatedAt,
	}
}

func platformArtifactResponsePayload(a model.PlatformArtifact) any {
	raw, ok := platformsafety.LookupImmutableContentJSON(a.Content)
	if !ok {
		return model.PlatformArtifactResponse{Artifact: a}
	}
	return rawPlatformArtifactResponse{Artifact: toRawContentPlatformArtifact(a, raw)}
}

func consumerArtifactResponsePayload(result consumerArtifactLookup) any {
	raw, ok := platformsafety.LookupImmutableContentJSON(result.Artifact.Content)
	if !ok {
		return result
	}
	a := result.Artifact
	return rawConsumerArtifactLookup{
		Artifact: rawContentPlatformArtifact{
			ID:                 a.ID,
			ArtifactKind:       a.ArtifactKind,
			Scope:              a.Scope,
			ScopeKey:           a.ScopeKey,
			SchemaVersion:      a.SchemaVersion,
			Generation:         a.Generation,
			GenerationSequence: a.GenerationSequence,
			Status:             a.Status,
			ContentHash:        a.ContentHash,
			Content:            json.RawMessage(raw),
			ValidationResults:  a.ValidationResults,
			CompatibilityFloor: a.CompatibilityFloor,
			Metadata:           a.Metadata,
			CreatedByType:      a.CreatedByType,
			CreatedByID:        a.CreatedByID,
			Provenance:         a.Provenance,
			CreatedAt:          a.CreatedAt,
			UpdatedAt:          a.UpdatedAt,
		},
		Assignment: result.Assignment,
		Release:    result.Release,
	}
}

// Called only after the complete per-request authorization, artifact/input
// checks and final owner recheck. No cache hits, partial disclosure or 304s.
func writeAssignedConsumerArtifact(w http.ResponseWriter, r *http.Request, result consumerArtifactLookup) {
	payload := consumerArtifactResponsePayload(result)
	tag := strconv.Quote(result.Artifact.ContentHash)
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("ETag", tag)
	if result.Artifact.ArtifactKind == model.PlatformArtifactKindDNSAnswerBundle {
		w.Header().Add("Vary", "Accept-Encoding")
		// Exactly the opt-in produced by Go's default HTTP transport. Complex
		// preference lists, duplicates and exclusions use legacy behavior.
		values := r.Header.Values("Accept-Encoding")
		if len(values) == 1 && strings.EqualFold(strings.TrimSpace(values[0]), "gzip") && r.Header.Get("Range") == "" {
			select {
			case signedDNSGzipActive <- struct{}{}:
				defer func() { <-signedDNSGzipActive }()
				var z *gzip.Writer
				select {
				case z = <-signedDNSGzipIdle:
					z.Reset(w)
				default:
					z, _ = gzip.NewWriterLevel(w, gzip.BestSpeed)
				}
				defer func() {
					z.Reset(io.Discard)
					select {
					case signedDNSGzipIdle <- z:
					default:
					}
				}()
				w.Header().Set("ETag", "W/"+tag)
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Content-Encoding", "gzip")
				w.WriteHeader(http.StatusOK)
				if err := json.NewEncoder(z).Encode(payload); err == nil {
					_ = z.Close()
				}
				return
			default:
			}
		}
	}
	httpx.WriteJSON(w, http.StatusOK, payload)
}
