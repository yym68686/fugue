# The parent and lock belong to root. Fleet installs the lock before
# enrollment, then waits for the predecessor updater to exit.
fugue_cluster_execution_allowed() {
  [ ! -e /var/lib/fugue-host/cluster.fenced ] && [ ! -L /var/lib/fugue-host/cluster.fenced ]
}

fugue_enter_cluster_execution() {
  if [ -d /var/lib/fugue-host ] || [ -L /var/lib/fugue-host ]; then
    [ ! -L /var/lib/fugue-host ] || return 1
    command -v flock >/dev/null 2>&1 || return 1
    exec 8<>/var/lib/fugue-host/ownership.lock || return 1
    if ! flock -s -n 8 || ! fugue_cluster_execution_allowed; then
      # A standalone heartbeat reads the manager's selection under its
      # exclusive lock. Do not carry our rejected shared lease into it.
      exec 8>&-
      return 1
    fi
    return 0
  fi
  fugue_cluster_execution_allowed
}
