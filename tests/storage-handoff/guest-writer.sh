#!/bin/sh
# Synthetic QEMU storage guest only. Refuse missing state, a different
# backing store or ambiguous shutdown. This is not a host installer.
set -eu
umask 077
test "$(hostname)" = store
test -r /guest-server.sh
test -f /pool/leases/registered
action=$1 volume=$2 instance=$3
case "$volume" in a) member=1 ;; b) member=2 ;; c) member=3 ;; *) exit 2 ;; esac
case "$instance" in ''|0*|*[!0-9]*) exit 2 ;; esac
test "$instance" -le 100000
dir=/pool/leases
exec 9>"$dir/$volume.lock"
flock -x 9
test "$(awk '$2=="/pool" && $3=="ext4"{print $1}' /proc/mounts)" != ''
quotaon -pP /pool |grep -q ' is on'
target=/pool/services/$volume
test "$target" = "$(readlink -f "$target")"
test "$(stat -c %u "$target")" = $((40000+member))
test "$(lsattr -pd "$target" |awk '{print $1}')" = 17001
name=$volume$instance
base=/state/$name
current=$dir/$volume
boot=$(cat /proc/sys/kernel/random/boot_id)
disk=$(blkid -s UUID -o value "$(awk '$2=="/pool"{print $1}' /proc/mounts)")
test "$disk" = "$(cat "$dir/registered")"
inode=$(stat -c %i "$target")
test -s "$current"
read -r previous status device root owner key <"$current"
test "$device" = "$disk" && test "$root" = "$inode" || exit 31
save() {
  printf '%s %s %s %s %s %s\n' "$instance" "$1" "$disk" "$inode" "$boot" "$key" > "$current.new"
  /bin/sync "$current.new"
  mv "$current.new" "$current"
  /bin/sync -f "$dir"
}
wait_for() {
  for counter in $(seq 1 160); do
    if test -s "$base/$1";then return;fi
    kill -0 "$(cat "$base/pid")" 2>/dev/null || break
    sleep .1
  done
  cat "$base/log"
  exit 51
}
case "$action" in
  issue)
    test "$instance" = "$((previous+1))" && test "$status" = drained || exit 21
    # Reattaching a parent cannot by itself exclude the old server.
    test "$boot" = "$owner" || exit 22
    test "$4" != "$key" || exit 24
    test ! -e "$base"
    mkdir -m 0700 "$base"
    key=$4
    echo "$key" >"$base/peer"
    save issuing
    ip netns add "$name"
    ip link add "w$name" type wireguard
    wg genkey >"$base/private"
    port=$((40100+member))
    addr=10.99.$member.1
    client=10.99.$member.2
    wg set "w$name" private-key "$base/private" listen-port "$port" peer "$key" allowed-ips "$client/32"
    ip link set "w$name" netns "$name"
    ip -n "$name" link set "w$name" name writer
    /bin/setsid /sbin/ip netns exec "$name" /bin/unshare --mount --propagation private --pid --fork --mount-proc \
      /bin/sh /guest-server.sh "$base" "$target" "$addr" "$client" "$((40000+member))" \
      >"$base/log" 2>&1 </dev/null 9>&- &
    echo $! >"$base/pid"
    wait_for ready
    test "$(ip netns exec "$name" wg show writer peers)" = "$key"
    save active
    echo PEER "$(wg pubkey <"$base/private")"
    ;;
  withdraw)
    test "$previous" = "$instance" && test "$boot" = "$owner" || exit 21
    test "$status" != drained || exit 0
    test "$status" = active || test "$status" = draining || exit 23
    test "$key" = "$(cat "$base/peer")"
    save draining
    touch "$base/stop"
    wait_for drained
    for counter in $(seq 1 150);do
      if ! kill -0 "$(cat "$base/pid")" 2>/dev/null; then break;fi
      sleep .1
    done
    if kill -0 "$(cat "$base/pid")" 2>/dev/null;then exit 52;fi
    if test -e /run/netns/"$name";then
      test -z "$(ip netns pids "$name")"
      ip netns del "$name"
    fi
    test ! -e /run/netns/"$name"
    if test "$action" = withdraw && test "$#" -gt 3 && test "$4" = interrupt; then exit 73;fi
    save drained
    ;;
  *) exit 2 ;;
esac
