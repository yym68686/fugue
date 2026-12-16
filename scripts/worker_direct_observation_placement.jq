# The chart is also used by the already-serving etcd relay. Apply the exact
# worker-only placement here, never as an implicit toleration on that chart.
def selected: .kind=="Deployment" and .metadata.name==$relay;
if length!=6 or ([.[]|select(.kind=="Deployment")]|length)!=2 or ([.[]|select(selected)]|length)!=1
then error("unexpected resource inventory for the worker metrics comparison")
else
  {apiVersion:"v1",kind:"List",items:(map(
    if $tenant!="" and selected then
      if (.spec.template.spec.tolerations//[])!=[] or
         (.spec.template.spec.nodeSelector|keys)!=["kubernetes.io/hostname"]
      then error("unexpected pre-existing placement on the Edge metrics relay")
      else
        .spec.template.spec.nodeSelector["fugue.io/tenant-id"]=$tenant |
        .spec.template.spec.tolerations=[
          {key:"fugue.io/tenant",operator:"Equal",value:$tenant,effect:"NoSchedule"},
          {key:"fugue.io/dedicated",operator:"Equal",value:"edge",effect:"NoSchedule"}]
      end
    else . end
  ))}
end
