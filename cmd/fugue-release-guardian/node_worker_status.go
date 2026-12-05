package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"time"

	"fugue/internal/releaseguardian"
	"k8s.io/client-go/kubernetes"
)

// This is an operator readback inside the existing Guardian deployment.
// No new public HTTP endpoint, release authority, or runner permission.
func runNodeWorkerStatus(args []string, out io.Writer) error {
	if (len(args) != 2 && len(args) != 3) || out == nil || os.Getenv("FUGUE_RELEASE_GUARDIAN_ROLE") != "guardian" {
		return errors.New("node-worker-status requires a Guardian, group and exact journal or submission identity")
	}
	targets, err := parseTargets(os.Getenv("FUGUE_RELEASE_GUARDIAN_TARGETS"))
	if err != nil || len(targets) == 0 {
		return errors.Join(errors.New("release Guardian has no configured namespace"), err)
	}
	ns := targets[0].Namespace
	for _, target := range targets {
		if target.Namespace != ns {
			return errors.New("node Worker status cannot span namespaces")
		}
	}
	config, err := loadKubeConfig()
	if err != nil {
		return err
	}
	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		return err
	}
	store, err := releaseguardian.NewAuthorityStore(client, ns)
	if err != nil {
		return err
	}
	ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	var status releaseguardian.NodeWorkerStatus
	if len(args) == 3 {
		status, err = store.ReadNodeWorkerSubmissionStatus(ctx, args[0], args[1], args[2])
	} else {
		status, err = store.ReadNodeWorkerStatus(ctx, args[0], args[1])
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(status)
}
