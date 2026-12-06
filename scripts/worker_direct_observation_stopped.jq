.spec.replicas==0 and .metadata.generation==.status.observedGeneration and
(.status.replicas//0)==0 and (.status.terminatingReplicas//0)==0
