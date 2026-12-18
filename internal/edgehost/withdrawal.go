package edgehost

import (
	"encoding/json"
	"errors"
	"time"
)

// A signature covers the canonical digest of these observations, not a
// generic "approved" flag. All evidence is collected while withdrawn. The
// probe report is independent of the host and tied to the observed boot.
type Withdrawal struct {
	Machine              string    `json:"machine"`
	Boot                 string    `json:"boot"`
	Role                 string    `json:"role"`
	Predecessor          string    `json:"predecessor"`
	Observed             time.Time `json:"observed"`
	SelectionGone        time.Time `json:"selection_gone"`
	DNSExpires           time.Time `json:"dns_expires"`
	AdvertisementExpires time.Time `json:"advertisement_expires"`
	Inventory            string    `json:"inventory"`
	ExternalReport       string    `json:"external_report"`
	AlternateCoverage    string    `json:"alternate_coverage"`
	CurrentConnections   *uint64   `json:"current_connections"`
	Inflight             *uint64   `json:"inflight"`
	SSHConsumers         *uint64   `json:"ssh_consumers"`
	ClusterConsumers     *uint64   `json:"cluster_consumers"`
	AuthorityReport      string    `json:"authority_report"`
}

func (w Withdrawal) Digest() string {
	raw, _ := json.Marshal(w)
	return digest(raw)
}

func (w Withdrawal) check(r Release, now time.Time) error {
	if w.Machine != r.Machine || w.Boot != r.Boot || w.Role != r.Role || w.Predecessor != r.Predecessor || w.Digest() != r.Withdrawal {
		return errors.New("withdrawal does not cover the exact predecessor")
	}
	if !digestPattern.MatchString(w.ExternalReport) || !digestPattern.MatchString(w.Inventory) ||
		!digestPattern.MatchString(w.AlternateCoverage) {
		return errors.New("incomplete independent coverage or inventory")
	}
	if w.Observed.After(now) || now.Sub(w.Observed) >= 2*time.Minute || w.SelectionGone.IsZero() || w.Observed.Before(w.SelectionGone) {
		return errors.New("missing or stale traffic withdrawal")
	}
	if w.CurrentConnections == nil || *w.CurrentConnections != 0 || w.Inflight == nil || *w.Inflight != 0 {
		return errors.New("connection drain incomplete")
	}
	switch r.Role {
	case "edge":
		if w.DNSExpires.Before(w.SelectionGone) || w.AdvertisementExpires.IsZero() ||
			w.DNSExpires.After(w.Observed) || w.AdvertisementExpires.After(w.Observed) {
			return errors.New("outstanding DNS or HTTP/3 discovery leases")
		}
		if w.SSHConsumers == nil || *w.SSHConsumers != 0 || w.ClusterConsumers == nil || *w.ClusterConsumers != 0 {
			return errors.New("cluster or SSH consumers remain")
		}
	case "dns":
		if !digestPattern.MatchString(w.AuthorityReport) {
			return errors.New("alternate authority has not passed independent checks")
		}
	default:
		return errors.New("unknown withdrawal role")
	}
	return nil
}
