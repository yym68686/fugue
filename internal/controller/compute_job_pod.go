package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"fugue/internal/runtime"
	"fugue/internal/store"
)

const jobOwnerLabel = "fugue.io/compute-job"

// The user supplies neither an arbitrary pull target nor any pod attributes.
// Reject split releases: every ready source container must attest the same
// deployed reference and digest. A mutable tag is never passed to the job.
func activeJobImage(ref string, pods []kubePod) (string, error) {
	var pinned string
	for _, pod := range pods {
		if pod.Metadata.DeletionTimestamp != "" || pod.Status.Phase != "Running" {
			continue
		}
		for _, container := range pod.Spec.Containers {
			if container.Image != ref {
				continue
			}
			for _, st := range pod.Status.ContainerStatuses {
				if st.Name != container.Name || !st.Ready || st.State.Running == nil {
					continue
				}
				digest := imageDigest(st.ImageID)
				if digest == "" || imageDigest(ref) != "" && imageDigest(ref) != digest {
					return "", errors.New("source image identity unavailable")
				}
				next := imageRefWithDigest(ref, digest)
				if next == "" || pinned != "" && next != pinned {
					return "", errors.New("source image identities disagree")
				}
				pinned = next
			}
		}
	}
	if pinned == "" {
		return "", errors.New("no ready source for this job")
	}
	return pinned, nil
}

func computeJobName(id string) string { return strings.ReplaceAll(id, "_", "-") }

func jobAPIBase(c *kubeClient, j store.ComputeJobClaim) string {
	return "/api/v1/namespaces/" + url.PathEscape(c.effectiveNamespace(runtime.NamespaceForTenant(j.TenantID)))
}

func jobPod(j store.ComputeJobClaim, image string, scheduling runtime.SchedulingConstraints, remaining int64) map[string]any {
	name := computeJobName(j.ID)
	r := j.Resources
	resources := map[string]string{
		"cpu": fmt.Sprintf("%dm", r.CPU), "memory": fmt.Sprintf("%dMi", r.Memory),
		"ephemeral-storage": fmt.Sprintf("%dMi", r.Ephemeral),
	}
	// A required Secret is created only after the exact pod UID is durable.
	// A lost create response can leave a pending pod, never a second execution.
	return map[string]any{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": map[string]any{"name": name, "labels": map[string]string{jobOwnerLabel: j.ID}},
		"spec": map[string]any{
			"restartPolicy": "Never", "automountServiceAccountToken": false, "enableServiceLinks": false,
			"nodeSelector": scheduling.NodeSelector, "tolerations": scheduling.Tolerations,
			"activeDeadlineSeconds": remaining, "terminationGracePeriodSeconds": 5,
			"securityContext": map[string]any{"runAsNonRoot": true, "runAsUser": 10001, "runAsGroup": 10001, "seccompProfile": map[string]string{"type": "RuntimeDefault"}},
			"containers": []map[string]any{{
				"name": "task", "image": image, "imagePullPolicy": "IfNotPresent",
				"command":         j.Inputs.Command,
				"envFrom":         []map[string]any{{"secretRef": map[string]any{"name": name, "optional": false}}},
				"resources":       map[string]any{"requests": resources, "limits": resources},
				"securityContext": map[string]any{"allowPrivilegeEscalation": false, "capabilities": map[string]any{"drop": []string{"ALL"}}},
			}},
		},
	}
}

func issueJobInputs(ctx context.Context, c *kubeClient, j store.ComputeJobClaim) error {
	name := computeJobName(j.ID)
	secret := map[string]any{
		"apiVersion": "v1", "kind": "Secret", "immutable": true,
		"metadata": map[string]any{"name": name, "ownerReferences": []map[string]string{{
			"apiVersion": "v1", "kind": "Pod", "name": name, "uid": j.PodUID,
		}}},
		"stringData": j.Inputs.SecretEnv,
	}
	path := jobAPIBase(c, j) + "/secrets"
	status, err := c.doJSON(ctx, http.MethodPost, path, secret, nil)
	if err == nil {
		return nil
	}
	if status == http.StatusConflict {
		// The first response might have been lost. Never overwrite an object.
		var current struct {
			Immutable bool `json:"immutable"`
			Metadata  struct {
				Owners []kubePodOwnerReference `json:"ownerReferences"`
			} `json:"metadata"`
		}
		_, err = c.doJSON(ctx, http.MethodGet, path+"/"+name, nil, &current)
		owners := current.Metadata.Owners
		if err == nil && current.Immutable && len(owners) == 1 && owners[0].Kind == "Pod" && owners[0].Name == name && owners[0].UID == j.PodUID {
			return nil
		}
	}
	// Never include an API response containing a Secret in controller logs.
	return fmt.Errorf("job input delivery not confirmed, status %d", status)
}

func jobLogTail(ctx context.Context, c *kubeClient, j store.ComputeJobClaim) *store.ComputeJobLogs {
	path := jobAPIBase(c, j) + "/pods/" + computeJobName(j.ID) + "/log?container=task&limitBytes=65537"
	status, body, err := c.doRaw(ctx, http.MethodGet, path, nil, "")
	if err != nil || status != http.StatusOK {
		return nil
	}
	truncated := len(body) > store.JobLogLimit
	if truncated {
		body = body[len(body)-store.JobLogLimit:]
	}
	// PostgreSQL text accepts UTF-8, excluding NUL. Do not discard the exit
	// receipt when a child process writes arbitrary binary data.
	text := strings.ToValidUTF8(strings.ReplaceAll(string(body), "\x00", "?"), "?")
	return &store.ComputeJobLogs{JobID: j.ID, Available: true, Truncated: truncated, Text: text}
}

func jobPodRead(ctx context.Context, c *kubeClient, j store.ComputeJobClaim) (kubePod, bool, error) {
	var pod kubePod
	// Use a direct read to bind the execution UID, not an eventually consistent cache.
	status, err := c.doJSON(ctx, http.MethodGet, jobAPIBase(c, j)+"/pods/"+computeJobName(j.ID), nil, &pod)
	if status == http.StatusNotFound {
		return kubePod{}, false, nil
	}
	if err != nil {
		return kubePod{}, false, err
	}
	if pod.ObservedUID == "" || pod.Metadata.Labels[jobOwnerLabel] != j.ID || j.PodUID != "" && pod.ObservedUID != j.PodUID {
		return kubePod{}, false, errors.New("job pod identity mismatch")
	}
	return pod, true, nil
}

func removeJobPod(ctx context.Context, c *kubeClient, j store.ComputeJobClaim, version string) error {
	if j.PodUID == "" {
		return errors.New("missing job pod UID")
	}
	guard := map[string]string{"uid": j.PodUID}
	if version != "" {
		guard["resourceVersion"] = version
	}
	request := map[string]any{"kind": "DeleteOptions", "apiVersion": "v1", "preconditions": guard}
	status, err := c.doJSON(ctx, http.MethodDelete, jobAPIBase(c, j)+"/pods/"+computeJobName(j.ID), request, nil)
	if status == http.StatusNotFound {
		return nil
	}
	return err
}

func jobDeadline(j store.ComputeJobClaim) time.Time {
	return j.CreatedAt.Add(time.Duration(j.Timeout) * time.Second)
}
