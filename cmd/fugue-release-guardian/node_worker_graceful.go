package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strconv"
	"strings"
	"time"

	"fugue/internal/edgegroupfront"
	"fugue/internal/releaseguardian"
)

// A running natural-only Front cannot acquire deadline support in place.
// A new release may request one graceful protocol shutdown for an exact
// journal. It cannot change the Front mode, kill a process or infer success.
const gracefulDrainJournal = "FUGUE_RELEASE_GUARDIAN_GRACEFUL_DRAIN_JOURNAL"

func gracefulDrainRequested(d releaseguardian.RetainedDrain) bool {
	return exactSHA256Digest(d.Journal.Digest) && os.Getenv(gracefulDrainJournal) == d.Journal.Digest &&
		d.Grant.HealthyAt.Equal(d.Grant.Start)
}

// A protocol reload affects the whole old listener. Do not request it
// when the kernel shows connections outside this Front's pending drain.
func (a *frontAuthorityActivator) checkGracefulPredecessor(ctx context.Context, d releaseguardian.RetainedDrain, r nodeWorkerRuntime, remaining uint64) error {
	read, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	raw, err := a.executor.Exec(read, a.config.Namespace, r.prior.pod.Name, "caddy", "cat", "/proc/net/tcp", "/proc/net/tcp6")
	if err != nil {
		return err
	}
	httpPort, httpsPort := workerSlotPorts(d.Journal.Expected.ActiveSlot)
	if d.Journal.OverlapPredecessor {
		httpPort, httpsPort = 38080, d.Journal.PredecessorHTTPSPort()
	}
	n, err := workerSlotSockets(raw, httpPort, httpsPort)
	if err != nil || n == 0 || uint64(n) != remaining {
		return errors.Join(errors.New("retained listener and Front connection counts disagree"), err)
	}
	return nil
}

// A config round-trip could restore stale routes or expose private key
// material. Read just the pinned listener, PATCH the identical value with
// its ETag and request a forced reload under the activation file lock.
// Only a later observation of the original Front can finish the handoff.
const gracefulWorkerReload = `set -eu
state=$1
expected=$2
port=$3
until=$4
[ "$FUGUE_EDGE_CADDY_LISTEN_ADDR" = ":$port" ]
[ "$FUGUE_EDGE_CADDY_ADMIN_URL" = "http://127.0.0.1:2019" ]
exec 9<"$state.lock"
flock -sn 9
[ "$(sha256sum < "$state" | cut -d' ' -f1)" = "$expected" ]
path=/config/apps/http/servers/fugue_edge/listen/0
addr="\":$port\""
get=$(printf 'GET %s HTTP/1.1\r\nHost: 127.0.0.1:2019\r\nConnection: close\r\n\r\n' "$path" | nc -w 2 127.0.0.1 2019 | tr -d '\r')
[ "$(printf '%s\n' "$get" | head -n1)" = "HTTP/1.1 200 OK" ]
[ "$(printf '%s\n' "$get" | tail -n1)" = "$addr" ]
tag=$(printf '%s\n' "$get" | awk -v p="\"$path" '$1=="Etag:" && $2==p && $3 ~ /^[0-9a-f]+"$/ && NF==3 {print $3}')
[ "$(printf '%s' "$tag" | wc -c)" -eq 17 ]
[ "$(date +%s)" -lt "$until" ]
reply=$(printf 'PATCH %s HTTP/1.1\r\nHost: 127.0.0.1:2019\r\nConnection: close\r\nContent-Type: application/json\r\nCache-Control: must-revalidate\r\nIf-Match: "%s %s\r\nContent-Length: %s\r\n\r\n%s' "$path" "$path" "$tag" "${#addr}" "$addr" | nc -w 5 127.0.0.1 2019 | tr -d '\r' | head -n1)
[ "$reply" = 'HTTP/1.1 200 OK' ]
printf 'reloaded\n'`

func (a *frontAuthorityActivator) requestGracefulDrain(ctx context.Context, d releaseguardian.RetainedDrain, r nodeWorkerRuntime, authorized time.Time) error {
	raw, err := json.Marshal(d.Grant.Serving)
	if err != nil {
		return err
	}
	deadline := authorized.Add(15 * time.Second)
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	out, err := a.executor.Exec(ctx, a.config.Namespace, r.prior.pod.Name, "edge", "/bin/sh", "-ec", gracefulWorkerReload,
		"drain", edgegroupfront.NativeStatePath, strings.TrimPrefix(shaDigest(append(raw, '\n')), "sha256:"),
		strconv.Itoa(int(d.Journal.PredecessorHTTPSPort())), strconv.FormatInt(deadline.Unix(), 10))
	if err != nil || string(out) != "reloaded\n" {
		return errors.Join(errors.New("graceful drain request unconfirmed, waiting for original Front observation"), err)
	}
	return nil
}
