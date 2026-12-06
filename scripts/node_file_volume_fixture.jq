def meta($name):
  {namespace:$ns,name:$name,labels:{"fugue.pro/node-file-volume-fixture":$run}};
def job($name; $command; $ready; $deadline):
  {apiVersion:"batch/v1",kind:"Job",metadata:(meta($name) |
    .annotations={"fugue.pro/node-uid":$nodeUID}),spec:{
    backoffLimit:0,activeDeadlineSeconds:$deadline,ttlSecondsAfterFinished:180,
    template:{metadata:{labels:(meta($name).labels)},spec:{
      restartPolicy:"Never",automountServiceAccountToken:false,enableServiceLinks:false,
      nodeSelector:{"kubernetes.io/hostname":$node},
      securityContext:{runAsNonRoot:true,runAsUser:65532,runAsGroup:65532,fsGroup:65532,seccompProfile:{type:"RuntimeDefault"}},
      volumes:[{name:"fixture",persistentVolumeClaim:{claimName:$owner}}],
      containers:[({name:"probe",image:$image,command:["/bin/sh","-ec",$command],
        volumeMounts:[{name:"fixture",mountPath:"/fixture"}],
        resources:{requests:{cpu:"5m",memory:"8Mi"},limits:{cpu:"30m",memory:"16Mi"}},
        securityContext:{readOnlyRootFilesystem:true,allowPrivilegeEscalation:false,capabilities:{drop:["ALL"]}}}
        + if $ready then {readinessProbe:{exec:{command:["/bin/sh","-ec","test \"$(head -n 1 /fixture/receipt)\" = fugue-exclusive-fixture"]},
                             timeoutSeconds:2,periodSeconds:2}} else {} end)]}}}};
if $kind=="policy" then
  {apiVersion:"networking.k8s.io/v1",kind:"NetworkPolicy",metadata:(meta("deny-fixture-network")|del(.labels)),
   spec:{podSelector:{},policyTypes:["Ingress","Egress"]}}
elif $kind=="owner" then
  job($owner;"umask 077; printf 'fugue-exclusive-fixture\\n' > /fixture/receipt; sync /fixture/receipt; sleep 125";true;230)
elif $kind=="contender" then
  job($owner+"-contender";"exit 86";false;65)
elif $kind=="claim" then
  {apiVersion:"v1",kind:"PersistentVolumeClaim",
   metadata:(meta($owner)|.ownerReferences=[{apiVersion:"batch/v1",kind:"Job",name:$owner,uid:$jobUID}]),
   spec:{accessModes:["ReadWriteOncePod"],volumeMode:"Filesystem",storageClassName:$class,
     resources:{requests:{storage:"64Mi"}}}}
else error("unexpected fixture object") end
