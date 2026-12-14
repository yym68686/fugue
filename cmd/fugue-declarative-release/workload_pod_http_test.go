package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fugue/internal/declarativerelease"
)

func TestIsolatedPodHTTPRequiresEverySourceAndSameTarget(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "kubectl")
	const program = `#!/bin/sh
set -eu
case "$*" in
  "get deployment observer --namespace control --output json --show-managed-fields --ignore-not-found")
    echo '{"spec":{"selector":{"matchLabels":{"instance":"shared"}},"template":{"metadata":{"labels":{"app.kubernetes.io/component":"observer"}}}}}' ;;
  "get pods --namespace control --selector app.kubernetes.io/component=observer,instance=shared --output json")
    echo '{"items":[{"metadata":{"name":"a"},"spec":{"containers":[{"name":"client"}]},"status":{"conditions":[{"type":"Ready","status":"True"}]}},{"metadata":{"name":"b"},"spec":{"containers":[{"name":"client"}]},"status":{"conditions":[{"type":"Ready","status":"True"}]}}]}' ;;
  "get daemonset listener --namespace control --output json")
    echo '{"spec":{"selector":{"matchLabels":{"app":"listener"}}}}' ;;
  "get pods --namespace control --selector app=listener --output json")
    uid=original
    if [ "$CASE" = changed ] && [ -f "$SEEN" ];then uid=replaced;fi
    printf '{"items":[{"metadata":{"name":"target","uid":"%s"},"spec":{"containers":[{"name":"worker","ports":[{"name":"health","containerPort":8200}]}]},"status":{"podIP":"192.0.2.40","conditions":[{"type":"Ready","status":"True"}]}}]}' "$uid" ;;
  "exec --stdin --namespace control "[ab]" --container client -- nc -w 5 192.0.2.40 8200")
    cat > "$SEEN"
    grep -q "GET /livez HTTP/1.1" "$SEEN" && grep -q "Host: 192.0.2.40:8200" "$SEEN" || exit 2
    if [ "$5" = b ];then
      case "$CASE" in
        failed) exit 5 ;;
        redirect) printf 'HTTP/1.1 302 Found\r\nLocation: /other\r\n\r\nlive';exit ;;
        status) printf 'HTTP/1.1 503 Unavailable\r\n\r\nlive';exit ;;
        malformed) printf 'live';exit ;;
        truncated) printf 'HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nlive';exit ;;
        wrong) printf 'HTTP/1.1 200 OK\r\n\r\nother';exit ;;
      esac
    fi
    printf 'HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nlive' ;;
  *) exit 42 ;;
esac
`
	if err := os.WriteFile(bin, []byte(program), 0700); err != nil {
		t.Fatal(err)
	}
	r := declarativerelease.PlanRelease{Workload: declarativerelease.Workload{Kind: "DaemonSet", Name: "listener", Namespace: "control", Container: "worker"}, Health: []declarativerelease.HealthProbe{{Type: "pod-http", Name: "listener", SourceWorkload: "observer", SourceContainer: "client", Expected: "live", Path: "/livez", Port: "health"}}}
	c := kubectlCluster{kubectl: bin, timeout: time.Second, readAttempts: 1}
	for _, name := range []string{"ok", "failed", "redirect", "status", "malformed", "truncated", "wrong", "changed"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("CASE", name)
			t.Setenv("SEEN", filepath.Join(t.TempDir(), "request"))
			digest, err := c.verifyProbes(context.Background(), r, declarativerelease.TargetIdentity{}, nil, declarativerelease.Observation{})
			if name == "ok" {
				if err != nil || digest == "" {
					t.Fatalf("both sources must observe target: %s %v", digest, err)
				}
				return
			}
			if err == nil || digest != "" {
				t.Fatalf("accepted invalid observation: %s", digest)
			}
			if name == "changed" && (errors.Is(err, errPodHTTPHealth) || !strings.Contains(err.Error(), "identity changed")) {
				t.Fatalf("identity drift misclassified: %v", err)
			}
		})
	}
}
