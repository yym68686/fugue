#!/bin/sh
# Keep both an append descriptor and a shared mapping on node1.
set -eu
test "$(hostname)" = node1
wait_file() {
    for tick in $(seq 1 150); do
        if test -s "/state/$1"; then return; fi
        sleep .1
    done
    ls -l /state
    cat /tmp/client.log /tmp/mapping.log
    exit 55
}
case "$1" in
lock)
    exec 4>>/data/epoch
    flock -xn 4
    echo 1 >/state/open
    while test ! -e /state/dirty; do sleep .05; done
    echo 1 >/state/issued
    printf stale >&4
    /bin/sync /proc/self/fd/4
    echo 1 >/state/accepted
    ;;
isolate)
    printf old >/data/epoch
    sync /data/epoch
    setsid /bin/sh /guest-partition.sh lock </dev/null >/tmp/client.log 2>&1 &
    echo $! >/state/process
    setsid /dirty </dev/null >/tmp/mapping.log 2>&1 &
    echo $! >/state/mapping
    wait_file open
    wait_file mapped
    test "$(readlink /proc/$(cat /state/process)/fd/4)" = /data/epoch
    ip link set eth0 down
    test "$(cat /sys/class/net/eth0/operstate)" = down
    touch /state/dirty
    wait_file issued
    wait_file cached
    test "$(cat /state/cached)" = x
    test ! -e /state/page-synced
    test ! -e /state/accepted
    ;;
reconnect)
    ip link set eth0 up
    ping -c1 -W5 10.77.1.1
    setsid /bin/sh -c 'printf late >/data/forbidden && sync /data/forbidden && touch /state/reopen' \
        </dev/null >/tmp/reopen 2>&1 &
    echo $! >/state/fresh
    ;;
verify)
    ping -c1 -W5 10.77.1.1
    cat /tmp/client.log /tmp/reopen /tmp/mapping.log
    kill -0 "$(cat /state/process)"
    kill -0 "$(cat /state/mapping)"
    test ! -e /state/accepted
    test ! -e /state/page-synced
    test ! -e /state/reopen
    ;;
*) exit 2 ;;
esac
