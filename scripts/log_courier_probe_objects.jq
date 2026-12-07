def meta($name): {name:$name,namespace:$ns};
def role($name): {matchLabels:{"fugue.pro/log-courier-probe":$name}};
def policy($name; $spec):
  {apiVersion:"networking.k8s.io/v1",kind:"NetworkPolicy",metadata:meta($name),spec:$spec};
def pod($name; $node; $credential; $command; $volumes; $mounts):
  {apiVersion:"v1",kind:"Pod",metadata:(meta($name)+{labels:role($name).matchLabels}),
   spec:{restartPolicy:"Never",activeDeadlineSeconds:150,terminationGracePeriodSeconds:2,
     automountServiceAccountToken:false,enableServiceLinks:false,
     nodeSelector:{"kubernetes.io/hostname":$node,"fugue.io/shared-pool":"internal","kubernetes.io/arch":"amd64"},
     securityContext:{runAsUser:65532,runAsGroup:65532,runAsNonRoot:true,fsGroup:65532,seccompProfile:{type:"RuntimeDefault"}},
     volumes:([{name:"peer",secret:{secretName:$credential,defaultMode:288}}]+$volumes),
     containers:[{name:"courier",image:$image,imagePullPolicy:"IfNotPresent",command:$command,
       env:[{name:"POD_IP",valueFrom:{fieldRef:{fieldPath:"status.podIP"}}}],
       securityContext:{allowPrivilegeEscalation:false,readOnlyRootFilesystem:true,capabilities:{drop:["ALL"]}},
       resources:{requests:{cpu:"10m",memory:"16Mi"},limits:{cpu:"100m",memory:"96Mi"}},
       volumeMounts:([{name:"peer",mountPath:"/peer",readOnly:true}]+$mounts)}]}};

("serve-"+$direction) as $serve | ("fetch-"+$direction) as $fetch |
[{port:19443,protocol:"TCP"}] as $ports |
[if $stage=="base" then
  {apiVersion:"v1",kind:"ResourceQuota",metadata:meta("bounded"),
   spec:{hard:{"count/pods":"4","count/secrets":"4","count/configmaps":"3","count/services":"0",
     "count/jobs.batch":"0","persistentvolumeclaims":"0"}}},
  policy("deny-network";{podSelector:{},policyTypes:["Ingress","Egress"]})
 elif $stage=="serve" then
  policy($serve;{podSelector:role($serve),policyTypes:["Ingress"],ingress:[{from:[{podSelector:role($fetch)}],ports:$ports}]}),
  policy($fetch;{podSelector:role($fetch),policyTypes:["Egress"],egress:[{to:[{podSelector:role($serve)}],ports:$ports}]}),
  pod($serve;$node;$serve;
      (["/bin/sh","-ec",$serveScript,"probe"]+$args);
      [{name:"fixture",configMap:{name:$serve}},{name:"checkpoint",emptyDir:{sizeLimit:"1Mi"}}];
      [{name:"fixture",mountPath:"/fixture",readOnly:true},{name:"checkpoint",mountPath:"/checkpoint"}])
 elif $stage=="fetch" then
  pod($fetch;$node;$fetch;
      (["/bin/sh","-ec",$fetchScript,"probe",$address]+$args);
      [{name:"checkpoint",emptyDir:{sizeLimit:"1Mi"}}];
      [{name:"checkpoint",mountPath:"/checkpoint"}])
 else error("unknown synthetic courier stage") end]
