# The only writable persistent mount is a dedicated probe subdirectory. This
# Pod cannot see a real CRI file, even if its receiver scope is later granted.
def env($name; $value): {name:$name,value:$value};
def field($name; $path):
  {name:$name,valueFrom:{fieldRef:{fieldPath:$path}}};
def address($ip; $port):
  {to:[{ipBlock:{cidr:($ip + "/32")}}],ports:[{protocol:"TCP",port:$port}]};
def probe:
  {exec:{command:["/bin/busybox","wget","-q","-O","/dev/null","http://127.0.0.1:7834/readyz"]},
   timeoutSeconds:3,periodSeconds:10};
{namespace:$system,name:$job,labels:{($selectorKey):$job}} as $meta |
{apiVersion:"networking.k8s.io/v1",kind:"NetworkPolicy",metadata:$meta,
 spec:{podSelector:{matchLabels:$meta.labels},policyTypes:["Ingress","Egress"],
   egress:[address($apiIP;443),address($endpointIP;6443)]}},
{apiVersion:"batch/v1",kind:"Job",
 metadata:($meta + {annotations:{"fugue.pro/node-uid":$nodeUID,"fugue.pro/storage-pvc-uid":$pvcUID,
   "fugue.pro/receiver-lease-uid":$leaseUID,"fugue.pro/source-commit":$revision}}),
 spec:{backoffLimit:0,activeDeadlineSeconds:210,ttlSecondsAfterFinished:3600,
   template:{metadata:{labels:$meta.labels},spec:{serviceAccountName:$receiver,automountServiceAccountToken:true,
     enableServiceLinks:false,restartPolicy:"Never",nodeSelector:{"kubernetes.io/hostname":$node},
     securityContext:{runAsUser:0,runAsGroup:0,seccompProfile:{type:"RuntimeDefault"}},
     volumes:[{name:"checkpoint",persistentVolumeClaim:{claimName:$receiver}},
              {name:"empty-cri",emptyDir:{sizeLimit:"4Mi"}},{name:"tmp",emptyDir:{sizeLimit:"4Mi"}}],
     containers:[{name:"standby",image:$image,imagePullPolicy:"IfNotPresent",
       command:["/bin/sh","-ec",
        "umask 077; mkdir -m 0700 /checkpoint/cursor; /usr/local/bin/fugue-telemetry-agent & agent=$!; trap 'kill -TERM \"$agent\" 2>/dev/null || true' TERM INT; for i in $(seq 1 70); do if ! kill -0 \"$agent\" 2>/dev/null; then wait \"$agent\"; exit 1; fi; sleep 1; done; kill -TERM \"$agent\"; wait \"$agent\""],
       securityContext:{allowPrivilegeEscalation:false,readOnlyRootFilesystem:true,capabilities:{drop:["ALL"]}},
       readinessProbe:probe,
       resources:{requests:{cpu:"10m",memory:"24Mi"},limits:{cpu:"150m",memory:"192Mi"}},
       volumeMounts:[{name:"checkpoint",mountPath:"/checkpoint",subPath:$job},
                     {name:"empty-cri",mountPath:"/empty-cri",readOnly:true},{name:"tmp",mountPath:"/tmp"}],
       env:[field("FUGUE_TELEMETRY_LOG_CHECKPOINT_NAMESPACE";"metadata.namespace"),
            field("FUGUE_TELEMETRY_LOG_NODE_NAME";"spec.nodeName"),
            env("FUGUE_TELEMETRY_AGENT_BIND_ADDR";"127.0.0.1:7834"),
            env("FUGUE_TELEMETRY_LOG_CHECKPOINT_NAME";$receiver),
            env("FUGUE_TELEMETRY_LOG_CHECKPOINT_DIRECTORY";"/checkpoint/cursor"),
            env("FUGUE_TELEMETRY_LOG_NODE_ROOT";"/empty-cri"),
            env("FUGUE_TELEMETRY_LOG_SPOOL_DIRECTORY";"/checkpoint/cursor/spool"),
            env("FUGUE_TELEMETRY_LOG_SPOOL_MAX_BYTES";"8388608"),
            env("FUGUE_TELEMETRY_LOG_SPOOL_WRITE";"true"),
            env("FUGUE_OBSERVABILITY_ENABLED";"true"),
            env("FUGUE_OBSERVABILITY_LOKI_URL";"http://127.0.0.1:1"),
            env("FUGUE_OBSERVABILITY_KUBERNETES_LOGS_ENABLED";"true"),
            env("FUGUE_OBSERVABILITY_KUBERNETES_LOG_NAMESPACES";$scope),
            env("FUGUE_OBSERVABILITY_KUBERNETES_LOG_POLL_INTERVAL";"15s"),
            env("FUGUE_OBSERVABILITY_KUBERNETES_LOG_QPS";"1"),
            env("FUGUE_OBSERVABILITY_KUBERNETES_LOG_BURST";"2")] }]}}}}
