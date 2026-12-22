package platformconfig

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"

	"fugue/internal/model"
)

// RouteBlock identifies the traffic policy decision. It is never accepted as
// user intent or as evidence that an origin is healthy.
type RouteBlock string

const (
	StableReleaseNotReady RouteBlock = "stable_release_not_ready"
	CandidateUnavailable  RouteBlock = "candidate_unavailable"
	routeBlocksMetadata              = "traffic_route_blocks_v1"
)

func (b RouteBlock) Error() string {
	switch b {
	case StableReleaseNotReady:
		return "stable release is not ready for traffic"
	case CandidateUnavailable:
		return "candidate unavailable and stable fallback is not authorized"
	}
	return "invalid traffic decision"
}

// The v1 route payload is strict. Preserve its exact messages for old readers
// until the last v1 withdrawal checker retires. New readers use signed metadata.
const (
	legacyStableBlock    = "application traffic partition pending: stable release is not ready for traffic"
	legacyCandidateBlock = "application traffic partition pending: candidate unavailable and stable fallback is not authorized"
)

func (b RouteBlock) wireReason() string {
	switch b {
	case StableReleaseNotReady:
		return legacyStableBlock
	case CandidateUnavailable:
		return legacyCandidateBlock
	}
	return ""
}

func routeBlockKey(r RouteIntent) string {
	digest := sha256.Sum256([]byte(trafficRouteKey(r)))
	return hex.EncodeToString(digest[:])
}

func recordRouteBlocks(artifact *model.PlatformArtifact, routes []CompiledRoute) error {
	var blocks map[string]RouteBlock
	for _, r := range routes {
		if r.Status != model.EdgeRouteStatusUnavailable {
			continue
		}
		if blocks == nil {
			blocks = make(map[string]RouteBlock)
		}
		if r.BlockCode != "" {
			blocks[routeBlockKey(r.RouteIntent)] = r.BlockCode
		}
	}
	if blocks == nil {
		return nil
	}
	// Explicit {} distinguishes negative origin observations from historical
	// artifacts with no codes, even when their messages happen to coincide.
	data, err := json.Marshal(blocks)
	if err != nil {
		return err
	}
	artifact.Metadata[routeBlocksMetadata] = string(data)
	return nil
}

// Only typed evidence may authorize early replacement of a gray. The compiler
// writes an empty object for negative observations without a policy block.
func HasTypedRouteBlocks(child model.PlatformArtifact) bool {
	data, ok := child.Metadata[routeBlocksMetadata]
	return ok && data != "{}"
}

// TrafficDecisionRoutes is for verified artifacts. It decodes onto a copy
// without rewriting the signed payload, provenance or digest.
func TrafficDecisionRoutes(child model.PlatformArtifact) ([]CompiledRoute, error) {
	raw, err := json.Marshal(child.Content["routes"])
	if err != nil {
		return nil, err
	}
	var routes []CompiledRoute
	if err = json.Unmarshal(raw, &routes); err != nil {
		return nil, err
	}
	data, present := child.Metadata[routeBlocksMetadata]
	var blocks map[string]RouteBlock
	if present {
		if len(data) > 2<<20 || json.Unmarshal([]byte(data), &blocks) != nil || blocks == nil || len(blocks) > len(routes) {
			return nil, errors.New("invalid traffic decision metadata")
		}
	}
	for i := range routes {
		r := &routes[i]
		if !r.Enabled || r.Status != model.EdgeRouteStatusUnavailable || len(r.Upstreams) != 0 {
			continue
		}
		if !present {
			switch r.StatusReason {
			case legacyStableBlock:
				r.BlockCode = StableReleaseNotReady
			case legacyCandidateBlock:
				r.BlockCode = CandidateUnavailable
			}
			continue
		}
		key := routeBlockKey(r.RouteIntent)
		if code, ok := blocks[key]; ok {
			if code != StableReleaseNotReady && code != CandidateUnavailable {
				return nil, errors.New("unknown traffic decision")
			}
			r.BlockCode = code
			delete(blocks, key)
		}
	}
	if len(blocks) != 0 {
		return nil, errors.New("traffic decision does not bind an unavailable route")
	}
	return routes, nil
}
