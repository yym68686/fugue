package edgecontrol

import (
	"context"
	"errors"
	"log"
	"net/http"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"fugue/internal/model"
	"fugue/internal/trafficbinding"
)

// GroupDispatch controls delivery of a verified global gray bundle. It
// cannot publish, re-sign or download a second bundle. Only the identity
// needed for a conditional read survives the full-to-gray publication CAS.
type GroupDispatch struct {
	store        GroupBundleReaderStore
	mu           sync.Mutex
	binding      *model.TrafficReleaseBinding
	held, prior  string
	predecessor  *GroupPublishedBundle
	acknowledged bool
}

func NewGroupDispatch(store GroupBundleReaderStore) *GroupDispatch {
	return &GroupDispatch{store: store}
}

var dispatchPriorID = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,256}$`)

func globalGray(b *model.TrafficReleaseBinding) bool {
	return b != nil && b.ScopeKey == "global" && b.ReleaseChannel == model.PlatformArtifactReleaseChannelGray
}

// Called only after the authenticated response, group, projection and
// generation checks. Also runs on unchanged route content: DNS progress
// changes delivery order without requiring a new signature or ledger entry.
func (d *GroupDispatch) observe(ctx context.Context, group string, b *model.TrafficReleaseBinding, h http.Header, now time.Time) error {
	if d == nil || !globalGray(b) {
		return nil
	}
	values := h.Values("X-Fugue-Route-Dispatch")
	if len(values) != 1 {
		return ErrRouteIntentVersionBinding
	}
	var held, prior string
	if values[0] != "direct" {
		parts := strings.Split(values[0], " ")
		if len(parts) != 3 || parts[0] != "wait" || !topologyIdentityPattern.MatchString(parts[1]) || !dispatchPriorID.MatchString(parts[2]) || parts[2] == b.ReleaseID {
			return ErrRouteIntentVersionBinding
		}
		held, prior = parts[1], parts[2]
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if reflect.DeepEqual(b, d.binding) {
		if held == d.held && prior == d.prior {
			return nil
		}
		if held == "" {
			log.Printf("route dispatch group=%s fence=%d edge=%s dns_confirmed=true predecessor_ack=%t", group, b.FencingToken, d.held, d.acknowledged)
		}
	}
	var predecessor *GroupPublishedBundle
	if held != "" {
		current, err := readServingAuthority(ctx, d.store, group)
		if err != nil {
			return err
		}
		p := current.Published
		origin := p.Bundle.TrafficRelease
		if current.PublishedExists && origin != nil && origin.ReleaseID == prior && origin.ReleaseChannel == model.PlatformArtifactReleaseChannelFull &&
			origin.ScopeKey == b.ScopeKey && trafficbinding.ValidateGroup(origin, group, true) == nil && validateGroupPublishedBundle(group, p) == nil &&
			trafficbinding.LimitEvidenceTime(origin, p.Bundle.ValidUntil).After(now) {
			// Only an exact If-None-Match may use this publication. Retain no
			// routes, keys or signatures and never return an old response body.
			predecessor = &GroupPublishedBundle{Digest: p.Digest, PublicationSequence: p.PublicationSequence, RecoveryEpoch: p.RecoveryEpoch,
				GroupID: group, Bundle: model.EdgeRouteBundle{Generation: p.Bundle.Generation, ValidUntil: trafficbinding.LimitEvidenceTime(origin, p.Bundle.ValidUntil)}}
		}
	}
	d.acknowledged = false
	d.binding, d.held, d.prior, d.predecessor = trafficbinding.Clone(b), held, prior, predecessor
	return nil
}

var errDispatchPending = errors.New("waiting for confirmed DNS delivery")

// Never send an earlier publication to a new or advanced reader. On restart
// the old conditional identity is unknown, so wait for an authenticated
// dispatch observation. A full promotion or rollback always wins.
func (d *GroupDispatch) selectReader(p GroupPublishedBundle, edge, etag string, now time.Time) (GroupPublishedBundle, error) {
	b := p.Bundle.TrafficRelease
	if d == nil || !globalGray(b) || etag == strconv.Quote(p.Digest) {
		return p, nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if !reflect.DeepEqual(b, d.binding) {
		return GroupPublishedBundle{}, errDispatchPending
	}
	if edge != d.held {
		return p, nil
	}
	prev := d.predecessor
	if prev == nil || prev.GroupID != p.GroupID || prev.RecoveryEpoch != p.RecoveryEpoch || prev.PublicationSequence >= p.PublicationSequence ||
		!prev.Bundle.ValidUntil.After(now) || etag != strconv.Quote(prev.Digest) {
		return GroupPublishedBundle{}, errDispatchPending
	}
	if !d.acknowledged {
		d.acknowledged = true
		log.Printf("route dispatch group=%s fence=%d edge=%s predecessor_sequence=%d candidate_sequence=%d", p.GroupID, b.FencingToken, edge, prev.PublicationSequence, p.PublicationSequence)
	}
	return *prev, nil
}
