def managed:
  .metadata.labels["fugue.io/node-mode"]=="managed-owned";
def worker:
  .metadata.labels |
  (has("node-role.kubernetes.io/control-plane") or has("node-role.kubernetes.io/etcd")) | not;
def internal:
  .metadata.labels["fugue.io/shared-pool"]=="internal";
def declared_edge:
  .metadata.labels |
  (has("fugue.io/shared-pool") | not) and
  .["fugue.io/role.edge"]=="true" and .["fugue.io/node-health"]=="ready" and
  .["fugue.io/edge-location-status"]=="ready" and
  .["fugue.io/edge-group-id"]==$edge.group and .["fugue.io/edge-workload"]==$edge.workload;
($edge=={} or ($edge | type=="object" and keys==["group", "workload"] and
  (.group | type=="string" and length<=63 and test("^edge-group-[a-z0-9]+(-[a-z0-9]+)*$")) and
  (.workload=="static" or .workload=="dynamic"))) and
(.items | length)==2 and all(.items[];
  .metadata.deletionTimestamp==null and .spec.unschedulable!=true and
  .metadata.name==.metadata.labels["kubernetes.io/hostname"] and
  any(.status.conditions[]; .type=="Ready" and .status=="True") and
  any(.status.conditions[]; .type=="DiskPressure" and .status=="False")) and
any(.items[]; .metadata.name==$n and .metadata.uid==$a and managed and worker and
  (if $edge=={} then internal else declared_edge end)) and
any(.items[]; .metadata.name==$s and .metadata.uid==$b and managed and internal)
