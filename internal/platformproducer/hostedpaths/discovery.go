package hostedpaths

import (
	"encoding/json"
	"errors"
	"slices"
	"sync/atomic"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
)

type Paths struct {
	External []string
	Managed  []string
}

type pathHint struct {
	parent, intent string
	paths          Paths
}

// Discovery stores process-local hints. Selection still checks the verified
// full release and the current project intent in the write transaction.
type Discovery struct {
	withdrawalCursor atomic.Pointer[string]
	paths            atomic.Pointer[pathHint]
}

func (d *Discovery) WithdrawalCursor() string {
	if cursor := d.withdrawalCursor.Load(); cursor != nil {
		return *cursor
	}
	return ""
}

func (d *Discovery) AdvanceWithdrawalCursor(cursor string) {
	d.withdrawalCursor.Store(&cursor)
}

// Pending resolves changes from the validated intent that owns the parent.
func (d *Discovery) Pending(parent model.PlatformArtifact, intent platformconfig.PlatformIntent, load func(string) (model.PlatformArtifact, error), verify func(model.PlatformArtifact) error) (Paths, error) {
	if !slices.ContainsFunc(intent.DNS, func(r platformconfig.DNSIntent) bool {
		return r.Type == "FUGUE_ROUTE" && r.Route != nil && (r.RecordKind == model.EdgeDNSRecordKindCustomDomainTarget && !r.Route.ManagedHost || r.RecordKind == "hosted" && r.Route.ManagedHost)
	}) {
		return Paths{}, nil
	}
	previousGeneration := parent.Metadata["intent_generation"]
	if previousGeneration == intent.Generation && intent.Generation != "" {
		return Paths{}, nil
	}
	if hint := d.paths.Load(); hint != nil && hint.parent == parent.ContentHash && hint.intent == intent.Generation && hint.intent != "" {
		return clonePaths(hint.paths), nil
	}
	previous, err := load(previousGeneration)
	if err != nil {
		return Paths{}, err
	}
	if previous.Status != model.PlatformArtifactStatusValidated || verify(previous) != nil {
		return Paths{}, errors.New("selected external domain intent is not validated")
	}
	raw, err := json.Marshal(previous.Content)
	if err != nil {
		return Paths{}, err
	}
	var old platformconfig.PlatformIntent
	if err := json.Unmarshal(raw, &old); err != nil {
		return Paths{}, err
	}
	digest, err := platformconfig.Digest(old)
	if err != nil || digest != parent.Metadata["intent_digest"] {
		return Paths{}, errors.New("selected external domain intent lineage differs")
	}
	paths := Paths{External: platformconfig.ExternalChangedHosts(old, intent), Managed: platformconfig.ManagedChangedHosts(old, intent)}
	d.paths.Store(&pathHint{parent: parent.ContentHash, intent: intent.Generation, paths: paths})
	return clonePaths(paths), nil
}

func clonePaths(p Paths) Paths {
	return Paths{External: slices.Clone(p.External), Managed: slices.Clone(p.Managed)}
}
