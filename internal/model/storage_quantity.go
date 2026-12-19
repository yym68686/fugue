package model

import (
	"encoding/json"
	"errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"math"
	"regexp"
	"strconv"
	"strings"
)

// StorageQuantity is a string so omitempty distinguishes a missing key from "0".
// A scalar (not a pointer) lets the decoder reject explicit JSON null.
type StorageQuantity string

func (q *StorageQuantity) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return errors.New("capacity must be a quantity string")
	}
	n, err := ParseStorageBytes(s)
	if err != nil {
		return err
	}
	*q = CanonicalStorageQuantity(n)
	return nil
}

// Disallow fractional bytes and quantities outside the signed byte range.
// ParseQuantity alone rounds sub-byte values and saturates oversized BinarySI.
var quantityPattern = regexp.MustCompile(`^[+]?(?:[0-9]+(?:\.[0-9]+)?|\.[0-9]+)(?:[KMGTPE]i|[kKMGTPE]|[eE][+-]?[0-9]{1,2})?$`)

func ParseStorageBytes(raw string) (int64, error) {
	if len(raw) > 64 || !quantityPattern.MatchString(raw) {
		return 0, errors.New("expected a non-negative storage quantity in whole bytes")
	}
	q, err := resource.ParseQuantity(raw)
	if err != nil || q.Sign() < 0 {
		return 0, errors.New("invalid storage quantity")
	}
	// Reject precision that the Kubernetes parser would round away.
	number := strings.TrimLeft(raw, "+")
	if i := strings.IndexByte(number, '.'); i >= 0 {
		tail := number[i+1:]
		d := 0
		for d < len(tail) && tail[d] >= '0' && tail[d] <= '9' {
			d++
		}
		if d > 9 {
			return 0, errors.New("storage precision exceeds nine decimal places")
		}
	}
	if i := strings.IndexAny(number, "eE"); i >= 0 && i+1 < len(number) && number[i+1] != 'i' {
		if exp, err := strconv.Atoi(number[i+1:]); err != nil || exp < -9 || exp > 18 {
			return 0, errors.New("storage exponent outside supported range")
		}
	}
	if q.CmpInt64(math.MaxInt64) >= 0 {
		return 0, errors.New("storage quantity exceeds supported range")
	}
	n := q.Value()
	if n < 0 || q.CmpInt64(n) != 0 {
		return 0, errors.New("storage quantity must resolve to whole bytes")
	}
	return n, nil
}
func CanonicalStorageQuantity(n int64) StorageQuantity {
	return StorageQuantity(resource.NewQuantity(n, resource.BinarySI).String())
}
