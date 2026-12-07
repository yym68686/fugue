package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/routeprobe"
	"fugue/internal/routeproof"
)

func TestIndependentNodeWorkerCommitRequiresArmedPublication(t *testing.T) {
	const unavailable = "candidate TLS connection unavailable"
	base := routeprobe.Proof{
		Digest: "sha256:" + strings.Repeat("a", 64), Version: "fixture.p1.r1",
		EdgeID: "fixture-node", GroupID: "edge-group-fixture",
		TrafficRelease: &model.TrafficReleaseBinding{ReleaseID: "fixture-release", FencingToken: 12},
	}
	want, err := nodeWorkerPublicationDigest(base)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		arm  string
		read func(bool, routeprobe.Proof) (routeprobe.Proof, error)
		fail bool
	}{
		{"same publication, different observation", want, func(candidate bool, got routeprobe.Proof) (routeprobe.Proof, error) {
			if candidate {
				got.CheckedAt = time.Now()
				got.ValidUntil = got.CheckedAt.Add(time.Minute)
				got.OriginDispatch = &routeproof.OriginDispatch{Identity: got.Digest, ObservedAt: got.CheckedAt}
			}
			return got, nil
		}, false},
		{"predecessor advanced after arm", want, func(candidate bool, got routeprobe.Proof) (routeprobe.Proof, error) {
			if !candidate {
				got.Version = "fixture.p2.r1"
			}
			return got, nil
		}, true},
		{"candidate has different release with same route", want, func(candidate bool, got routeprobe.Proof) (routeprobe.Proof, error) {
			if candidate {
				changed := *got.TrafficRelease
				changed.FencingToken++
				got.TrafficRelease = &changed
			}
			return got, nil
		}, true},
		{"could not verify candidate", want, func(candidate bool, got routeprobe.Proof) (routeprobe.Proof, error) {
			if candidate {
				return routeprobe.Proof{}, errors.New(unavailable)
			}
			return got, nil
		}, true},
		{"missing armed publication", "", func(_ bool, _ routeprobe.Proof) (routeprobe.Proof, error) {
			t.Fatal("read publication without a valid independent arm")
			return routeprobe.Proof{}, nil
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := requireArmedNodeWorkerPublication(t.Context(), tc.arm, func(_ context.Context, candidate bool) (routeprobe.Proof, error) {
				return tc.read(candidate, base)
			})
			if (err != nil) != tc.fail {
				t.Fatalf("publication gate error = %v, want failure %t", err, tc.fail)
			}
		})
	}
}
