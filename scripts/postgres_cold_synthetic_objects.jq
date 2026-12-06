def metadata($name): {name:$name, namespace:$ns};
def selector($part): {matchLabels:{"fugue.pro/cold-copy-synthetic":$part}};
def pod($name; $part; $container; $extra):
  {apiVersion:"v1",kind:"Pod",metadata:(metadata($name)+{labels:selector($part).matchLabels}),
   spec:({restartPolicy:"Never",activeDeadlineSeconds:430,terminationGracePeriodSeconds:10,
          automountServiceAccountToken:false,enableServiceLinks:false,
          nodeSelector:{"kubernetes.io/hostname":$source,"fugue.io/shared-pool":"internal","kubernetes.io/arch":"amd64"},
          securityContext:{runAsUser:26,runAsGroup:26,runAsNonRoot:true,seccompProfile:{type:"RuntimeDefault"}},
          containers:[({image:$image, securityContext:{allowPrivilegeEscalation:false,capabilities:{drop:["ALL"]}},
                        resources:{requests:{cpu:"25m",memory:"64Mi"}, limits:{cpu:"350m",memory:"320Mi"}}}+$container)]}+$extra)};
[
 {apiVersion:"v1",kind:"ResourceQuota",metadata:metadata("synthetic-bound"),
  spec:{hard:{"count/pods":"5","persistentvolumeclaims":"1","requests.storage":"512Mi","count/secrets":"2",
              "count/services":"0","count/deployments.apps":"0","count/statefulsets.apps":"0"}}},
 {apiVersion:"networking.k8s.io/v1",kind:"NetworkPolicy",metadata:metadata("synthetic-deny"),
  spec:{podSelector:{},policyTypes:["Ingress","Egress"]}},
 {apiVersion:"networking.k8s.io/v1",kind:"NetworkPolicy",metadata:metadata("direct-copy-fixture"),
  spec:{podSelector:selector("source"),policyTypes:["Egress"],
        egress:[{to:[{podSelector:selector("receiver")}],ports:[{port:8730,protocol:"TCP"}]}]}},
 {apiVersion:"networking.k8s.io/v1",kind:"NetworkPolicy",metadata:metadata("receive-copy-fixture"),
  spec:{podSelector:selector("receiver"),policyTypes:["Ingress"],
        ingress:[{from:[{podSelector:selector("source")}],ports:[{port:8730,protocol:"TCP"}]}]}},
 {apiVersion:"networking.k8s.io/v1",kind:"NetworkPolicy",metadata:metadata("fixture-runner-api"),
  spec:{podSelector:selector("runner"),policyTypes:["Egress"],
        egress:[{to:([$api,$endpoint]|unique|map({ipBlock:{cidr:(.+"/32")}})),
                 ports:[{port:443,protocol:"TCP"},{port:6443,protocol:"TCP"}]}]}},
 {apiVersion:"v1",kind:"ServiceAccount",metadata:metadata("synthetic-runner"),automountServiceAccountToken:false},
 {apiVersion:"rbac.authorization.k8s.io/v1",kind:"Role",metadata:metadata("synthetic-runner"),
  rules:[
   {apiGroups:[""],resources:["pods","persistentvolumeclaims"],verbs:["get","create","patch","delete"]},
   {apiGroups:[""],resources:["pods/exec"],resourceNames:["cold-copy-source"],verbs:["create"]},
   {apiGroups:[""],resources:["pods/log"],resourceNames:["cold-copy-receiver","cold-copy-seed-verify","cold-copy-replay"],verbs:["get"]},
   {apiGroups:[""],resources:["secrets"],verbs:["create","delete"]}]},
 {apiVersion:"rbac.authorization.k8s.io/v1",kind:"RoleBinding",metadata:metadata("synthetic-runner"),
  roleRef:{apiGroup:"rbac.authorization.k8s.io",kind:"Role",name:"synthetic-runner"},
  subjects:[{kind:"ServiceAccount",name:"synthetic-runner",namespace:$ns}]},
 pod("cold-copy-source"; "source";
     {name:"postgres",command:["sh","-ec",$prepare,"fixture","430"],
      readinessProbe:{exec:{command:["test","-f","/fixture/prepared"]},periodSeconds:4},
      volumeMounts:[{name:"source-data",mountPath:"/fixture"}]};
     {securityContext:{runAsUser:26,runAsGroup:26,runAsNonRoot:true,fsGroup:26,seccompProfile:{type:"RuntimeDefault"}},
      volumes:[{name:"source-data",emptyDir:{sizeLimit:"128Mi"}}]}),
 pod("cold-copy-runner"; "runner"; {name:"runner",command:["sleep","430"]};
     {serviceAccountName:"synthetic-runner",automountServiceAccountToken:true})
]
