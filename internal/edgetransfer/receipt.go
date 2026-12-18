// Package edgetransfer describes cumulative metadata at the transfer filter.
// No receipt is a delivery confirmation or a resource charge.
package edgetransfer

import (
	"bytes"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"
)

const MaxBatch = 256
const MaxBody = 512 << 10

type Batch struct {
	Group    string    `json:"edge_group_id"`
	Receipts []Receipt `json:"receipts"`
}
type Ack struct {
	Digest string `json:"sha256"`
}

type Receipt struct {
	Sequence          int64     `json:"sequence"`
	Transaction       string    `json:"transaction"`
	Node              string    `json:"node"`
	Tenant            string    `json:"tenant"`
	App               string    `json:"application"`
	Release           string    `json:"release"`
	Generation        string    `json:"generation"`
	Endpoint          string    `json:"endpoint"`
	Started           time.Time `json:"started"`
	Updated           time.Time `json:"updated"`
	Phase             string    `json:"phase"`
	HTTPStatus        int       `json:"http_status,omitempty"`
	RequestForwarded  int64     `json:"request_forwarded"`
	ResponseForwarded int64     `json:"response_forwarded"`
}

// A missing counter is an unknown measurement. A reported zero is a
// measured value. Never let the JSON zero value turn the former into the latter.
func (r *Receipt) UnmarshalJSON(data []byte) error {
	type wire Receipt
	row := wire{RequestForwarded: -1, ResponseForwarded: -1}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(&row); err != nil {
		return err
	}
	if row.RequestForwarded < 0 || row.ResponseForwarded < 0 {
		return errors.New("missing or negative transfer counters")
	}
	*r = Receipt(row)
	return nil
}

var transactionID = regexp.MustCompile("^[a-f0-9]{32}$")
var ErrConflict = errors.New("conflicting transfer observations")

func validID(s string) bool {
	return len(s) > 0 && len(s) <= 256 && strings.TrimSpace(s) == s && !strings.ContainsAny(s, "\r\n\x00")
}

func (b Batch) Valid() bool {
	if !validID(b.Group) || len(b.Receipts) == 0 || len(b.Receipts) > MaxBatch {
		return false
	}
	seen := make(map[string]bool, len(b.Receipts))
	for _, r := range b.Receipts {
		if !r.Valid() || seen[r.Transaction] || r.Node != b.Receipts[0].Node {
			return false
		}
		seen[r.Transaction] = true
	}
	return true
}

func (r Receipt) Valid() bool {
	if !transactionID.MatchString(r.Transaction) || r.Sequence < 1 || r.Started.IsZero() || r.Updated.Before(r.Started) ||
		r.RequestForwarded < 0 || r.ResponseForwarded < 0 || r.HTTPStatus != 0 && (r.HTTPStatus < 200 || r.HTTPStatus > 599) {
		return false
	}
	for _, v := range []string{r.Node, r.Tenant, r.App, r.Release, r.Generation, r.Endpoint} {
		if !validID(v) {
			return false
		}
	}
	switch r.Phase {
	case "pending", "withdrawn":
		return (r.Phase == "pending" && r.Sequence == 1 || r.Phase == "withdrawn" && r.Sequence == 2) && r.RequestForwarded == 0 && r.ResponseForwarded == 0 && r.HTTPStatus == 0
	case "uploaded", "progress", "ok", "abort":
		return r.Sequence >= 2
	}
	return false
}

// Latest is order independent. In particular, replaying a partial segment
// after the final segment was acknowledged must not overwrite a terminal.
func Latest(a, b Receipt) (Receipt, error) {
	if a.Sequence == b.Sequence {
		if a != b {
			return Receipt{}, ErrConflict
		}
		return a, nil
	}
	if a.Sequence > b.Sequence {
		a, b = b, a
	}
	if a.Transaction != b.Transaction || a.Node != b.Node || a.Tenant != b.Tenant || a.App != b.App ||
		a.Release != b.Release || a.Generation != b.Generation || a.Endpoint != b.Endpoint || !a.Started.Equal(b.Started) ||
		a.Phase == "ok" || a.Phase == "abort" || a.Phase == "withdrawn" ||
		a.RequestForwarded > b.RequestForwarded || a.ResponseForwarded > b.ResponseForwarded || a.HTTPStatus != 0 && a.HTTPStatus != b.HTTPStatus {
		return Receipt{}, ErrConflict
	}
	return b, nil
}
