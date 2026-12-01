package main

import (
	"context"
	"errors"
	"net/netip"
	"path/filepath"
	"strings"
	"time"

	"fugue/internal/productioncontrol"
	"fugue/internal/releaseguardian"
	"fugue/internal/releaseguardian/participation"
)

func runParticipationDraftSweep(ctx context.Context, args []string, emit func(any) error, now func() time.Time) error {
	if len(args) != 4 || !filepath.IsAbs(args[1]) || !filepath.IsAbs(args[2]) || args[3] == "" {
		return errors.New(usage)
	}
	draft, err := readSubmission(args[1])
	if err != nil {
		return err
	}
	kube, err := readKubeObservationConfig(args[2], args[3])
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	report, err := participation.SweepKubernetesDraft(ctx, draft, kube, releaseguardian.ObserveParticipationRecovery, now)
	if err != nil {
		return err
	}
	if err := emit(report); err != nil {
		return err
	}
	if report.Status == "partial" {
		return errors.New("participation draft sweep could not observe every member")
	}
	return nil
}

func runParticipationSweep(ctx context.Context, args []string, emit func(any) error, now func() time.Time) error {
	publicRoutes := len(args) >= 6 && args[len(args)-1] == "--public-route-probes"
	if publicRoutes {
		args = args[:len(args)-1]
	}
	recovery := participation.RecoveryObserver(releaseguardian.ObserveParticipationRecovery)
	var frontScoped bool
	if len(args) >= 6 {
		if cidrs, ok := strings.CutPrefix(args[len(args)-1], "--front-pod-cidrs="); ok {
			networks := make([]netip.Prefix, 0, 8)
			for raw := range strings.SplitSeq(cidrs, ",") {
				prefix, err := netip.ParsePrefix(raw)
				if err != nil || len(networks) == cap(networks) {
					return errors.New("provide up to eight comma-separated Front Pod CIDRs")
				}
				networks = append(networks, prefix)
			}
			var err error
			recovery, err = releaseguardian.NewParticipationFrontObserver(networks, publicRoutes)
			if err != nil {
				return err
			}
			args = args[:len(args)-1]
			frontScoped = true
		}
	}
	if (len(args) != 5 && len(args) != 6) || !filepath.IsAbs(args[1]) || !filepath.IsAbs(args[2]) || args[3] == "" {
		return errors.New(usage)
	}
	if publicRoutes && (!frontScoped || len(args) != 6) {
		return errors.New("public recovery route probes require the Front Pod CIDRs and the private DNS observation token directory")
	}
	var interval time.Duration
	if args[4] != "once" {
		var err error
		interval, err = time.ParseDuration(args[4])
		if err != nil || interval < time.Minute || interval > time.Hour {
			return errors.New("participation sweep interval must be between 1m and 1h")
		}
	}
	var dns func(string, string) (*participation.DNSObserver, error)
	if len(args) == 6 {
		if !filepath.IsAbs(args[5]) {
			return errors.New("participation sweep requires an absolute observation token directory")
		}
		dns = func(origin, node string) (*participation.DNSObserver, error) {
			raw, err := readFile(filepath.Join(args[5], node+".token"), 4096, true)
			if err != nil {
				return nil, errors.New("member observation token is unavailable")
			}
			defer clear(raw)
			return participation.NewDNSObserver(origin, string(raw))
		}
	}
	for ctx.Err() == nil {
		var report participation.ParticipationSweep
		var clusterID string
		started := now().UTC()
		kube, err := readKubeObservationConfig(args[2], args[3])
		if err == nil {
			err = withJournalDeadline(ctx, args[1], true, 5*time.Minute, func(ctx context.Context, j *productioncontrol.Journal, cluster string) error {
				var err error
				clusterID = cluster
				report, err = participation.SweepKubernetes(ctx, j, cluster, kube, dns, recovery, now)
				return err
			})
		}
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			report = participation.ParticipationSweep{
				Kind: "participation_topology_shadow", Cluster: clusterID, Status: "unavailable", Reason: err.Error(),
				StartedAt: started, FinishedAt: now().UTC(),
			}
		}
		if err := emit(report); err != nil {
			return err
		}
		if interval == 0 {
			if report.Status == "partial" {
				return errors.New("participation sweep could not observe every member")
			}
			return err
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
	return nil
}
