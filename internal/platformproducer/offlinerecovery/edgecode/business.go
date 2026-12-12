package edgecode

import (
	"bytes"
	"context"
	"net/url"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
)

func (r Reader) workerBusinessSuccess(ctx context.Context, base string, worker *corev1.Pod) time.Time {
	if worker.UID == "" || worker.Name == "" || worker.DeletionTimestamp != nil {
		return time.Time{}
	}
	path := base + "/pods/" + url.PathEscape(worker.Name)
	var port int32
	for _, container := range worker.Spec.Containers {
		if container.Name != "edge" {
			continue
		}
		for _, declared := range container.Ports {
			if declared.Name == "health" && declared.Protocol == corev1.ProtocolTCP {
				port = declared.ContainerPort
			}
		}
	}
	if port < 1 || port > 65535 {
		return time.Time{}
	}
	raw, err := r.readBody(ctx, path+":"+strconv.Itoa(int(port))+"/proxy/metrics", 8<<20, "text/plain")
	if err != nil {
		return time.Time{}
	}
	at := businessSuccessTime(raw, time.Now().UTC())
	if at.IsZero() || at.Before(worker.CreationTimestamp.Time) {
		return time.Time{}
	}
	var current corev1.Pod
	if r.readJSON(ctx, path, &current, 8<<20, false) != nil || current.UID != worker.UID || current.DeletionTimestamp != nil {
		return time.Time{}
	}
	return at
}

// Parse the worker's fixed-point timestamp without rounding a request across a failure boundary.
func businessSuccessTime(metrics []byte, now time.Time) time.Time {
	const metric = "fugue_edge_last_business_success_timestamp_seconds"
	var success time.Time
	for line := range bytes.Lines(metrics) {
		if !bytes.HasPrefix(line, []byte(metric)) {
			continue
		}
		fields := strings.Fields(string(line))
		if len(fields) != 2 || fields[0] != metric || !success.IsZero() {
			return time.Time{}
		}
		whole, fraction, found := strings.Cut(fields[1], ".")
		if !found || len(fraction) != 9 {
			return time.Time{}
		}
		seconds, err := strconv.ParseUint(whole, 10, 63)
		if err != nil || seconds == 0 || seconds > uint64(now.Unix()) {
			return time.Time{}
		}
		nanos, err := strconv.ParseUint(fraction, 10, 32)
		if err != nil {
			return time.Time{}
		}
		success = time.Unix(int64(seconds), int64(nanos)).UTC()
		if success.After(now) {
			return time.Time{}
		}
	}
	return success
}
