package main

import (
	"context"
	"errors"
	"path/filepath"
	"time"

	"fugue/internal/productioncontrol"
	"fugue/internal/releaseguardian"
	"fugue/internal/releaseguardian/participation"
)

func runParticipationSweep(ctx context.Context, args []string, emit func(any) error, now func() time.Time) error {
	if (len(args) != 5 && len(args) != 6) || !filepath.IsAbs(args[1]) || !filepath.IsAbs(args[2]) || args[3] == "" {
		return errors.New(usage)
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
				report, err = participation.SweepKubernetes(ctx, j, cluster, kube, dns, releaseguardian.ObserveParticipationRecovery, now)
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
