def managed:
  .metadata.labels["fugue.io/node-mode"]=="managed-owned";
def worker:
  .metadata.labels |
  (has("node-role.kubernetes.io/control-plane") or has("node-role.kubernetes.io/etcd")) | not;
def internal:
  .metadata.labels["fugue.io/shared-pool"]=="internal";
def blocking_taints:
  [.spec.taints[]? | select(.effect=="NoSchedule" or .effect=="NoExecute") | del(.timeAdded)];
def declared_edge:
  (.metadata.labels |
    (has("fugue.io/shared-pool") | not) and
    .["fugue.io/role.edge"]=="true" and .["fugue.io/node-health"]=="ready" and
    .["fugue.io/edge-location-status"]=="ready" and .["fugue.io/tenant-id"]==$edge.tenant and
    .["fugue.io/edge-group-id"]==$edge.group and .["fugue.io/edge-workload"]==$edge.workload) and
  (blocking_taints | sort_by(.key) |
    . == [{key:"fugue.io/tenant",effect:"NoSchedule",value:$edge.tenant}] or
    . == [{key:"fugue.io/dedicated",effect:"NoSchedule",value:"edge"},
          {key:"fugue.io/tenant",effect:"NoSchedule",value:$edge.tenant}]);
($edge=={} or ($edge | type=="object" and keys==["group", "tenant", "workload"] and
  (.group | type=="string" and length<=63 and test("^edge-group-[a-z0-9]+(-[a-z0-9]+)*$")) and
  (.tenant | type=="string" and test("^tenant_[a-zA-Z0-9_-]{1,56}$")) and
  (.workload=="static" or .workload=="dynamic"))) and
(.items | length)==2 and all(.items[];
  .metadata.deletionTimestamp==null and .spec.unschedulable!=true and
  .metadata.name==.metadata.labels["kubernetes.io/hostname"] and
  any(.status.conditions[]; .type=="Ready" and .status=="True") and
  any(.status.conditions[]; .type=="DiskPressure" and .status=="False")) and
any(.items[]; .metadata.name==$n and .metadata.uid==$a and managed and worker and
  (if $edge=={} then internal and blocking_taints==[] else declared_edge end)) and
any(.items[]; .metadata.name==$s and .metadata.uid==$b and managed and internal and blocking_taints==[])
