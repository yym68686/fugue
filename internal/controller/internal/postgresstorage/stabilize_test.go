package postgresstorage

import (
	"bytes"
	"context"
	"errors"
	"fugue/internal/testkit"
	"log"
	"strings"
	"sync"
	"testing"
)

type storageReader struct {
	recorded   string
	claim      Claim
	expandable bool
	classErr   error
}

func (r storageReader) ClusterStorage(context.Context, string, string) (string, bool, error) {
	return r.recorded, r.recorded != "", nil
}

func (r storageReader) DataClaims(context.Context, string, string) ([]string, error) {
	return []string{"db-1"}, nil
}

func (r storageReader) ClaimStorage(context.Context, string, string) (Claim, bool, error) {
	return r.claim, true, nil
}

func (r storageReader) AllowsExpansion(context.Context, string) (bool, error) {
	return r.expandable, r.classErr
}

func TestPreserveSize(t *testing.T) {
	lookupErr := errors.New("class lookup failed")
	for _, tc := range []struct {
		name, desired, expected string
		reader                  storageReader
		err                     error
	}{
		{name: "preserve legacy claim", desired: "5Gi", expected: "1Gi", reader: storageReader{claim: Claim{Capacity: "1Gi", StorageClass: "local"}}},
		{name: "fall back to claim request", desired: "5Gi", expected: "1Gi", reader: storageReader{claim: Claim{Request: "1Gi"}}},
		{name: "preserve preexisting larger capacity", desired: "1Gi", expected: "5Gi", reader: storageReader{claim: Claim{Capacity: "5Gi", StorageClass: "expand"}, classErr: lookupErr}},
		{name: "allow supported expansion", desired: "5Gi", reader: storageReader{claim: Claim{Capacity: "1Gi", StorageClass: "expand"}, expandable: true}},
		{name: "retain larger recorded spec", desired: "5Gi", reader: storageReader{recorded: "5Gi", claim: Claim{Capacity: "1Gi"}}},
		{name: "forward class read failure", desired: "5Gi", reader: storageReader{claim: Claim{Capacity: "1Gi", StorageClass: "local"}, classErr: lookupErr}, err: lookupErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var s Stabilizer
			size, err := s.PreserveSize(context.Background(), tc.reader, nil, "tenant", "db", tc.desired)
			testkit.Requiref(t, !(size != tc.expected || !errors.Is(err, tc.err)), "preserve size = %q, %v; want %q, %v", size, err, tc.expected, tc.err)
		})
	}
}

func TestMigrationRequiredNoticeIsEmittedOnceAcrossReconciles(t *testing.T) {
	var s Stabilizer
	var out bytes.Buffer
	logger := log.New(&out, "", 0)
	reader := storageReader{recorded: "5Gi", claim: Claim{Capacity: "1Gi"}}
	var reconciles sync.WaitGroup
	for range 16 {
		reconciles.Go(func() {
			if size, err := s.PreserveSize(context.Background(), reader, logger, "tenant", "db", "5Gi"); size != "" || err != nil {
				t.Errorf("preserve size = %q, %v; want unchanged", size, err)
			}
		})
	}
	reconciles.Wait()
	if got := strings.Count(out.String(), "explicit data migration is required"); got != 1 {
		t.Fatalf("expected one migration-required log, got %d: %s", got, out.String())
	}
}
