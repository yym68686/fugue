#!/bin/bash
set -euo pipefail
# Usage: capacity.sh REPORT|--fleet|--published NEW_OUTPUT FLOWS POOLS HOLD RAMP HTTP_MAJOR
[[ $# == 7 && ! -e "$2" ]]
git diff --quiet HEAD --
harness=$(git rev-parse HEAD)
umask 077
route=${CAPACITY_ROUTE:-instance}
memory=967m
source_env=(-e FUGUE_EDGE_INSTANCE_LEASE_DIR=/lab/leases
            -e FUGUE_EDGE_ROUTE_BUNDLE_BOOTSTRAP_CA_FILE=/lab/core.pem
            -e FUGUE_EDGE_ROUTE_BUNDLE_TOKEN_FILE=/lab/reader
            -e FUGUE_EDGE_ROUTE_BUNDLE_VERIFIER_KEYRING_FILE=/lab/verifier)
case "$route" in
 instance) ;;
 service)
  memory=512m
  source_env=(-e "INVOCATION_ID=$(python3 -c 'import uuid;print(uuid.uuid4().hex)')"
              -e FUGUE_EDGE_ROUTE_BUNDLE_BOOTSTRAP_CA_FILE=/lab/pair/ca.pem
              -e FUGUE_EDGE_ROUTE_BUNDLE_VERIFIER_KEYRING_FILE=/lab/pair/projection.pub)
  ;;
 *) echo "Unknown capacity path" >&2; exit 2 ;;
esac
mkdir "$2"
client_cpu=""
edge_cpu=""
if [[ "$1" == --fleet || "$1" == --published ]]; then
 # The harness may be newer than the selected binaries. Reuse the production
 # reader's run and digest checks without installing or signing anything.
 report=$(cd "$2" && pwd)/source
 python3 -B - "$report" "$1" <<'PYTHON'
import os, sys
from pathlib import Path
from scripts.edge_host_enrollment import HOSTS, distribute, gh, invoke, qualified, read

repo = os.environ["GITHUB_REPOSITORY"]
published = sys.argv[2] == "--published"
if published:
    # Test only the most recent package declaration on this checkout.
    # Fetch the workflow artifact, then compare both digests to the tag.
    revision = invoke("git", "log", "-1", "--format=%H", "--", "deploy/edge-host/package.json").decode().strip()
    runs = gh(f"repos/{repo}/actions/workflows/ci.yml/runs?head_sha={revision}&event=push&branch=main")
    run, = [r for r in runs["workflow_runs"] if r["head_sha"] == revision and r["conclusion"] == "success"]
    tag = gh(f"repos/{repo}/releases/tags/edge-host-{revision}")
    def asset(name):
        row, = [a for a in tag["assets"] if a["name"] == name]
        return row["digest"].removeprefix("sha256:")
    target = dict(revision=revision, run=run["id"], attempt=run["run_attempt"],
                  manifest=asset("manifest.json"), archive=asset("edge-host-linux-amd64.tar.gz"))
else:
    target = read(HOSTS)["transition"]
    if not target or target["engine"] != "haproxy":
        raise SystemExit("expected a declared HAProxy release")
work = Path(sys.argv[1])
work.mkdir()
_, archive = qualified(target, work, repo)
if published:
    distribute(target, archive, repo)
PYTHON
 unset GH_TOKEN
 revision=$(cat "$report/revision")
 client_cpu=1-3
 edge_cpu=0
else
 report=$(cd "$1" && pwd)
 revision=$harness
 [[ $(cat "$report/revision") == "$revision" ]]
fi
shift
arch=$(docker version --format '{{.Server.Arch}}')
out=$(cd "$1" && pwd)
echo "$harness" > "$out/harness"
echo "$revision" > "$out/revision"
tools="$out/tools"
mkdir "$tools"
archive="$report/edge-host-linux-$arch.tar.gz"
python3 - "$archive" "$tools" "$revision" "$arch" <<'PYTHON'
import hashlib, json, pathlib, sys, tarfile
archive, tools, revision, arch = sys.argv[1:]
with tarfile.open(archive, "r:gz") as package:
    m = json.load(package.extractfile("manifest.json"))
    if m["revision"] != revision or m["arch"] != arch:
        raise SystemExit("wrong candidate")
    for name in ("haproxy", "fugue-edge"):
        item = package.getmember("bin/" + name)
        if not item.isfile() or item.size > 256 << 20:
            raise SystemExit("invalid binary")
        data = package.extractfile(item).read()
        if m["files"][item.name] != hashlib.sha256(data).hexdigest():
            raise SystemExit("wrong executable hash")
        target = pathlib.Path(tools, name)
        target.write_bytes(data)
        target.chmod(0o700)
PYTHON
GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go test -trimpath -c ./internal/edge -o "$tools/lab.test"
id="$(id -u):$(id -g)"
client=""
edge=""
img=alpine:3.23@sha256:469c9ea410b9215eaee7976ba6c0639039b444be8e5d638f7abbada189971eb2
mkdir "$out/input"
cleanup(){
 [[ -z "$client" ]] || docker logs "$client" >"$out/client.log" 2>&1 || :
 [[ -z "$edge" ]] || docker logs "$edge" 2>&1 | gzip >"$out/edge.gz" || :
 for cid in "$edge" "$client"; do
   [[ -z "$cid" ]] || docker rm -f "$cid" >/dev/null 2>&1 || :
 done
}
trap cleanup EXIT
docker run -d --network none --user "$id" --cap-drop ALL --memory 2304m --cpus 3 --cpuset-cpus="$client_cpu" --ulimit nofile=65536:65536 -v "$tools:/tools:ro" -v "$out/input:/lab" -e FUGUE_ISOLATED_CAPACITY_LAB=1 -e CAPACITY_ROUTE="$route" -e FLOWS="$2" -e POOLS="$3" -e HOLD="$4" -e RAMP="$5" -e PROTO="$6" -e PROBE_INTERVAL="${PROBE_INTERVAL:-15s}" "$img" /tools/lab.test -test.v -test.run '^TestDedicatedEdgeCapacity$' -test.timeout 80m >"$out/client-id"
client=$(cat "$out/client-id")
for attempt in {1..20}; do if test -s "$out/input/env"; then break; fi; sleep 0.5; done
test -s "$out/input/env" || exit 1
docker run -d --network "container:$client" --user "$id" --cap-drop ALL --memory "$memory" --memory-swap "$memory" --cpus 1 --cpuset-cpus="$edge_cpu" --ulimit nofile=65536:65536 -v "$tools:/tools:ro" -v "$out/input:/lab:ro" -v "$out/input/identity:/var/run/fugue/edge-identity:ro" \
 --env-file "$out/input/env" "${source_env[@]}" -e FUGUE_EDGE_TOKEN=lab-simulation -e FUGUE_EDGE_CORE_BOOTSTRAP_IP=127.0.0.1 -e FUGUE_EDGE_CORE_BOOTSTRAP_CA_FILE=/lab/core.pem -e FUGUE_EDGE_ROUTE_BUNDLE_BOOTSTRAP_IP=127.0.0.1 -e FUGUE_EDGE_ROUTES_CACHE_PATH=/tmp/state/routes.json -e FUGUE_EDGE_AUTONOMY_WAL_PATH=/tmp/state/autonomy.wal -e FUGUE_EDGE_REQUEST_BODY_BUFFER_PATH=/tmp/state/req -e FUGUE_EDGE_ASSET_CACHE_PATH=/tmp/state/http -e PATH=/tools:/usr/bin:/bin -e GOMAXPROCS=1 "$img" /tools/fugue-edge serve-haproxy /lab 127.0.0.1:18443 >"$out/edge-id"
edge=$(cat "$out/edge-id")
docker exec -i "$edge" sh -s >"$out/resources" <<'SAMPLE' &
cd /sys/fs/cgroup
while :; do
  now=$(date +%s)
  awk -v t="$now" '{v[$1]=$2} END{print t,"bytes",v["anon"],v["file"],v["kernel"],v["sock"]}' memory.stat
  for dir in /proc/[0-9]*; do
    # Short-lived samplers can exit between the glob and the read.
    read -r role 2>/dev/null <"$dir/comm" || continue
    case "$role" in
      fugue-edge|haproxy)
        # Do not grant extra capabilities to read protected /proc entries.
        count=-1
        if [ -r "$dir/fd" ]; then count=$(ls -1 "$dir/fd" | wc -l); fi
        echo "$now $role $count"
        ;;
    esac
  done
  sleep 30
done
SAMPLE
docker exec "$edge" sh -c 'cd /sys/fs/cgroup; cat memory.max memory.swap.max cpu.max; while :;do echo "$(date +%s) $(cat memory.current) $(cat memory.peak) $(awk "/^(sock|anon|file|kernel) / {print \$2}" memory.stat|xargs) $(awk "/^usage_usec/ {print \$2}" cpu.stat) $(cat pids.current)"; sleep 5; done' >"$out/mem" 2>&1 &
for role in "$edge" "$client";do
 docker exec -i "$role" sh -s >"$out/$role.stats" 2>&1 <<'SAMPLE' &
cd /sys/fs/cgroup
while :; do
  date +%s
  grep "^Udp:" /proc/net/snmp
  grep -E "^usage_usec|^nr_throttled|^throttled_usec" cpu.stat
  if test -r cpu.pressure; then head -1 cpu.pressure; fi
  for file in memory.pressure io.pressure; do
    if test -r "$file"; then awk -v name="$file" '{print name,$0}' "$file"; fi
  done
  awk '{print "memory.events",$0}' memory.events
  cat memory.current
  sleep 10
done
SAMPLE
done
sleep 2
if [ "$(docker inspect "$edge" --format '{{.State.Running}}')" != true ];then exit 1;fi
docker wait "$client" >"$out/client-code"
if [ "$(docker inspect "$edge" --format '{{.State.Running}}')" != true ];then
 docker inspect "$edge" --format '{{.State.Running}} {{.State.ExitCode}} {{.State.OOMKilled}}' >>"$out/final"
 if [[ "$route" == instance ]]; then docker cp "$edge":/tmp/state/receipts - |gzip >"$out/receipts.tar.gz"; fi
 exit 1
fi
docker exec "$edge" sh -c 'cd /sys/fs/cgroup; cat memory.events memory.peak; if test -d /tmp/state/receipts; then ls /tmp/state/receipts | wc -l; else echo 0; fi' >"$out/final"
date +%s >"$out/drain-began"
docker kill --signal=TERM "$edge" >/dev/null
for attempt in {1..30};do if [ "$(docker inspect "$edge" --format '{{.State.Running}}')" != true ];then break;fi;sleep 5;done
date +%s >"$out/drain-end"
docker inspect "$edge" --format '{{.State.Running}} {{.State.ExitCode}} {{.State.OOMKilled}}' >>"$out/final"
if [[ "$route" == instance ]]; then docker cp "$edge":/tmp/state/receipts - |gzip >"$out/receipts.tar.gz"; fi
finish_status=$(cat "$out/client-code")
cleanup
trap - EXIT
python3 tests/edge-event/reconcile.py "$out" "$route" | tee "$out/report.json"
test "$finish_status" = 0
