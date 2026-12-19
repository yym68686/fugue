import base64
import copy
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

from scripts import reconcile_managed_ssh_runtime as runtime

TEST_ENVIRONMENT = "unit"


class ManagedSSHRuntimeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        directory = tempfile.TemporaryDirectory(prefix="fugue-ssh-test-pki-")
        cls.addClassCleanup(directory.cleanup)
        path = Path(directory.name)

        def openssl(*args):
            subprocess.run(["openssl", *args], cwd=path, check=True, timeout=10, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        openssl("req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-noenc", "-days", "2", "-subj", "/CN=fixture-ca", "-keyout", "ca.key", "-out", "ca.pem", "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign")
        openssl("req", "-new", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-noenc", "-subj", "/CN=fixture-gateway", "-keyout", "tls.key", "-out", "gateway.csr")
        (path / "extensions.cnf").write_text("basicConstraints=critical,CA:FALSE\n" "keyUsage=critical,digitalSignature\n" "extendedKeyUsage=clientAuth\n")
        openssl("x509", "-req", "-in", "gateway.csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-set_serial", "2", "-days", "1", "-extfile", "extensions.cnf", "-out", "tls.crt")
        cls.gateway_data = {name: base64.b64encode((path / name).read_bytes()).decode()
                            for name in ("ca.pem", "tls.crt", "tls.key")}

    def test_service_backed_retirement_requires_complete_transport_identity(self):
        config,receipt,state,writes,kube=self.fixture()
        edge={'edge_id':'edge-a','edge_group_id':'group-a','namespace':'test-system','pod_labels':{'slot':'front-a'},'public_address':'192.0.2.10','public_service':'public-ssh','service_uid':'service-a','image':'registry.example/front@sha256:'+'d'*64}
        config['runtime']['required_edges']=[edge]
        runtime.validate(config,receipt)
        edge['binding_publication']={'port_start':24000,'port_end':25000,'intent_digest':'sha256:'+'e'*64}
        runtime.validate(config,receipt)
        edge['publication_suspended'] = True
        runtime.validate(config,receipt)
        edge['publication_suspended'] = 'true'
        with self.assertRaises(ValueError):runtime.validate(config,receipt)
        edge['publication_suspended'] = True
        publication=[resource for resource in runtime.objects(config) if resource['kind']=='Role' and resource['metadata']['name']=='managed-ssh-public-binding']
        self.assertEqual(len(publication),1)
        self.assertEqual(publication[0]['rules'],[{'apiGroups':[''],'resources':['services'],'resourceNames':['public-ssh'],'verbs':['get','patch']}])
        for field in ('public_service','service_uid','image'):
            candidate=copy.deepcopy(config)
            del candidate['runtime']['required_edges'][0][field]
            with self.assertRaises(ValueError):runtime.validate(candidate,receipt)

    def fixture(self):
        receipt={"schema":"fugue.managed-ssh-image-receipt/v1","image":"registry.example/ssh@sha256:"+"a"*64,"helper_digest":"sha256:"+"b"*64,"architecture":"amd64","source_commit":"c"*40,"verified":True,"network_policy_enforced":True,"checks":["candidate-publication","native-ssh","native-scp","authorization-refresh","graceful-retirement","network-policy-allow-and-deny","unchanged-workload"]}
        options={"schema":"fugue.managed-ssh-runtime/v1","namespace":"test-ssh","runtime_ids":["runtime_test_1"],"releases":{"amd64":{"image":receipt["image"],"helper_digest":receipt["helper_digest"],"architecture":"amd64"}},"state_storage_class":"test-retained","api_servers":[{"cidr":"192.0.2.10/32","port":6443}],"ingress_namespace":"test-system","ingress_pod_labels":{"component":"front"},"controller_namespace":"test-system","controller_pod_labels":{"component":"ssh-control"},"ingress_cidrs":[],"required_edges":[],"rollback_retention_seconds":86400}
        config={"apiVersion":"ssh.fugue.dev/v1","kind":"ManagedSSHRuntimeIntent","generation":1,"expectedPreviousGeneration":0,"expectedPreviousDigest":"","controllerNamespace":"test-system","controllerAccount":"test-control","runtimeConfigMap":"test-runtime","tenantNamespaces":["test-tenant"],"runtime":options,"artifactReceiptDigest":runtime.digest(receipt),"artifactSourceCommit":receipt["source_commit"],"artifactRunID":123}
        state={}
        writes=[]
        def kube(args,value=None):
            if args[0]=="get":
                namespace=args[args.index('-n')+1] if '-n' in args else ''
                key=(args[1].lower(),namespace,args[2])
                if key==('namespace','','test-tenant'):
                    return json.dumps({'metadata':{'name':'test-tenant'}})
                return json.dumps(state[key]) if key in state else ''
            desired=copy.deepcopy(value)
            key=(desired['kind'].lower(),desired['metadata'].get('namespace',''),desired['metadata']['name'])
            if key in state and desired['metadata'].get('resourceVersion') != state[key]['metadata']['resourceVersion']:
                raise ValueError('stale resource version for '+desired['kind'])
            desired['metadata']['resourceVersion']=str(len(writes)+1)
            desired['metadata']['uid']='uid-'+desired['metadata']['name']
            state[(desired['kind'].lower(),desired['metadata'].get('namespace',''),desired['metadata']['name'])]=desired
            writes.append(desired)
            return ''
        return config,receipt,state,writes,kube

    def test_publishes_configuration_last_and_scopes_mutation(self):
        config,receipt,state,writes,kube=self.fixture()
        self.assertTrue(runtime.reconcile(config,receipt,kube)['verified'])
        self.assertEqual(writes[-1]['kind'],'ConfigMap')
        self.assertEqual(writes[0]['kind'],'Namespace')
        for resource in writes:
            self.assertNotIn(resource['kind'],['ClusterRole','ClusterRoleBinding','Deployment','Pod','Secret'])
            if resource['kind']=='Role' and resource['metadata']['namespace']=='test-tenant':
                granted={entry for rule in resource['rules'] for entry in rule['resources']}
                self.assertEqual(granted,{'pods','pods/exec','roles','rolebindings'})
        self.assertTrue(runtime.reconcile(config,receipt,kube)['verified'])

    def test_refuses_artifact_without_network_acceptance(self):
        config,receipt,state,writes,kube=self.fixture()
        receipt['network_policy_enforced']=False
        config['artifactReceiptDigest']=runtime.digest(receipt)
        with self.assertRaises(ValueError):
            runtime.reconcile(config,receipt,kube)
        self.assertEqual(writes,[])

    def node_fixture(self, previous=False):
        config, receipt, state, writes, kube = self.fixture()
        if previous:
            runtime.reconcile(config, receipt, kube)
            config.update(generation=2, expectedPreviousGeneration=1, expectedPreviousDigest=runtime.digest(config))
            writes.clear()
        enrollment = {"node": "worker-a", "tls_identity": "worker-a.ssh.internal", "tls_secret": "ssh-fixture-gateway", "address": "10.1.2.3:8443", "target": {"tenant_id": "tenant", "app_id": "app", "namespace": "test-tenant", "pod_name": "sandbox", "pod_uid": "pod-uid", "container": "workspace", "container_id": "containerd://" + "a"*64, "user": "root", "working_directory": "/workspace"}}
        config["runtime"]["node_executors"] = [enrollment]
        state["pod", "test-tenant", "sandbox"] = {"metadata": {"name": "sandbox", "namespace": "test-tenant", "uid": "pod-uid", "labels": {"fugue.pro/tenant-id": "tenant", "fugue.pro/app-id": "app"}}, "spec": {"nodeName": "worker-a", "containers": [{"name": "workspace"}]}, "status": {"containerStatuses": [{"name": "workspace", "containerID": enrollment["target"]["container_id"], "state": {"running": {}}}]}}
        state["node", "", "worker-a"] = {"metadata": {"name": "worker-a"}, "status": {"nodeInfo": {"operatingSystem": "linux", "architecture": "amd64", "containerRuntimeVersion": "containerd://2.2"}, "conditions": [{"type": "Ready", "status": "True"}]}}
        state["secret", "test-ssh", "ssh-fixture-gateway"] = {"metadata": {"name": "ssh-fixture-gateway", "namespace": "test-ssh"}, "type": "Opaque", "data": copy.deepcopy(self.gateway_data)}
        return config, receipt, state, writes, kube

    def test_node_transport_requires_exact_enrollment_and_continuity_receipt(self):
        config, receipt, _, _, _ = self.node_fixture()
        with self.assertRaisesRegex(ValueError, "API outage continuity"):
            runtime.validate(config, receipt)
        receipt["checks"].append("direct-runtime-api-outage-60s")
        config["artifactReceiptDigest"] = runtime.digest(receipt)
        runtime.validate(config, receipt)
        for address in ("192.0.2.3:8443", "127.0.0.1:8443", "10.1.2.3:0", "node.example:8443"):
            wrong = copy.deepcopy(config)
            wrong["runtime"]["node_executors"][0]["address"] = address
            with self.assertRaises(ValueError):
                runtime.validate(wrong, receipt)
        config["runtime"]["node_executors"].extend(config["runtime"]["node_executors"][:])
        with self.assertRaisesRegex(ValueError, "target-specific"):
            runtime.validate(config, receipt)

    def test_node_prerequisite_failures_keep_previous_production_intent_unchanged(self):
        for problem in ("pod missing", "pod replaced", "container restarted", "pod moved", "pod privileged", "node not ready", "node architecture", "secret missing", "secret terminating", "invalid key", "wrong CA"):
            with self.subTest(problem=problem):
                config, receipt, state, writes, kube = self.node_fixture(previous=True)
                receipt["checks"].append("direct-runtime-api-outage-60s")
                config["artifactReceiptDigest"] = runtime.digest(receipt)
                pod_key = ("pod", "test-tenant", "sandbox")
                node = state["node", "", "worker-a"]
                secret_key = ("secret", "test-ssh", "ssh-fixture-gateway")
                pod, secret = state[pod_key], state[secret_key]
                if problem == "pod missing":
                    del state[pod_key]
                elif problem == "pod replaced":
                    pod["metadata"]["uid"] = "next-uid"
                elif problem == "container restarted":
                    pod["status"]["containerStatuses"][0]["containerID"] = "containerd://" + "b"*64
                elif problem == "pod moved":
                    pod["spec"]["nodeName"] = "worker-b"
                elif problem == "pod privileged":
                    pod["spec"]["containers"][0]["securityContext"] = {"privileged": True}
                elif problem == "node not ready":
                    node["status"]["conditions"][0]["status"] = "False"
                elif problem == "node architecture":
                    node["status"]["nodeInfo"]["architecture"] = "arm64"
                elif problem == "secret missing":
                    del state[secret_key]
                elif problem == "secret terminating":
                    secret["metadata"]["deletionTimestamp"] = "2026-01-01T00:00:00Z"
                elif problem == "invalid key":
                    secret["data"]["tls.key"] = base64.b64encode(b"DO NOT LOG THIS KEY").decode()
                elif problem == "wrong CA":
                    secret["data"]["ca.pem"] = secret["data"]["tls.crt"]
                old_intent = copy.deepcopy(state["configmap", "test-system", "test-runtime"])
                with self.assertRaisesRegex(ValueError, "^node enrollment:") as error:
                    runtime.reconcile(config, receipt, kube)
                self.assertNotIn("DO NOT LOG", str(error.exception))
                self.assertEqual(writes, [])
                self.assertEqual(state["configmap", "test-system", "test-runtime"], old_intent)

    def test_verified_prerequisites_publish_intent_but_not_node_resources(self):
        config, receipt, _, writes, kube = self.node_fixture(previous=True)
        receipt["checks"].append("direct-runtime-api-outage-60s")
        config["artifactReceiptDigest"] = runtime.digest(receipt)
        result = runtime.reconcile(config, receipt, kube)
        self.assertEqual(result["generation"], 2)
        self.assertEqual(writes[-1]["kind"], "ConfigMap")
        self.assertFalse({"Deployment", "Node", "Pod", "Secret"} & {resource["kind"] for resource in writes})

    def test_local_candidate_stages_but_activation_requires_live_slot(self):
        config, receipt, state, writes, kube = self.node_fixture(previous=True)
        enrollment = config["runtime"]["node_executors"][0]
        enrollment["address"] = runtime.LOCAL_NODE
        del enrollment["tls_secret"]
        config["runtime"]["local_node_releases"] = copy.deepcopy(config["runtime"]["releases"])
        receipt["checks"].append("direct-runtime-api-outage-60s")
        config["artifactReceiptDigest"] = runtime.digest(receipt)
        with self.assertRaisesRegex(ValueError, "Unix socket outage continuity"):
            runtime.reconcile(config, receipt, kube)
        self.assertEqual(writes, [])
        receipt["checks"].append("local-node-socket-api-outage-60s")
        config["artifactReceiptDigest"] = runtime.digest(receipt)
        staged = runtime.reconcile(config, receipt, kube)
        self.assertTrue(staged["verified"])
        self.assertNotIn("activate_slot", config["runtime"]["node_executors"][0])
        desired = copy.deepcopy(config)
        desired.update(generation=3, expectedPreviousGeneration=2, expectedPreviousDigest=staged["digest"])
        desired["runtime"]["node_executors"][0]["activate_slot"] = "ssh-" + "a"*32
        writes.clear()
        with self.assertRaisesRegex(ValueError, "deployment.*missing"):
            runtime.reconcile(desired, receipt, kube)
        self.assertEqual(writes, [])
        self.assertEqual(state["configmap", "test-system", "test-runtime"]["metadata"]["annotations"][runtime.GENERATION], "2")

    def test_local_production_artifact_cannot_change_the_legacy_image(self):
        config, receipt, _, writes, kube = self.node_fixture(previous=True)
        # A local-only artifact selection can be staged while retaining the
        # existing image and route for all workloads.
        config["runtime"].pop("node_executors")
        config["runtime"]["local_node_releases"] = copy.deepcopy(config["runtime"]["releases"])
        config["runtime"]["releases"]["amd64"]["image"] = "registry.example/general@sha256:" + "e"*64
        receipt["checks"].append("local-node-socket-api-outage-60s")
        config["artifactReceiptDigest"] = runtime.digest(receipt)
        with self.assertRaisesRegex(ValueError, "cannot change the general runtime image"):
            runtime.reconcile(config, receipt, kube)
        self.assertEqual(writes, [])

    def general_upgrade(self, local=True):
        config, receipt, state, writes, kube = self.node_fixture(previous=True)
        if local:
            enrollment = config["runtime"]["node_executors"][0]
            enrollment["address"] = runtime.LOCAL_NODE
            del enrollment["tls_secret"]
            config["runtime"]["local_node_releases"] = copy.deepcopy(config["runtime"]["releases"])
        receipt["checks"].extend(["direct-runtime-api-outage-60s", "local-node-socket-api-outage-60s"])
        config["artifactReceiptDigest"] = runtime.digest(receipt)
        before = runtime.reconcile(config, receipt, kube)
        config.update(generation=3, expectedPreviousGeneration=2, expectedPreviousDigest=before["digest"],
                      artifactScope="general-image")
        receipt["image"] = "registry.example/ssh@sha256:" + "e"*64
        receipt["helper_digest"] = "sha256:" + "f"*64
        config["artifactReceiptDigest"] = runtime.digest(receipt)
        config["runtime"]["releases"]["amd64"].update(image=receipt["image"], helper_digest=receipt["helper_digest"])
        writes.clear()
        return config, receipt, state, writes, kube

    def suspended_edge(self, suspended=True, same_group=True):
        config, receipt, state, writes, kube = self.node_fixture(previous=True)
        receipt["checks"].append("direct-runtime-api-outage-60s")
        config["artifactReceiptDigest"] = runtime.digest(receipt)
        edges = config["runtime"]["required_edges"]
        for name, address in (("a", "192.0.2.1"), ("b", "192.0.2.2")):
            edges.append(dict(edge_id="edge-"+name, edge_group_id="group-one", namespace="test-system",
                              pod_labels={"slot": "front-"+name}, public_address=address,
                              public_service="public-"+name, service_uid="service-"+name,
                              image="registry.example/front@sha256:"+"d"*64,
                              binding_publication=dict(port_start=22000, port_end=23000,
                                                       intent_digest="sha256:"+"a"*64)))
        edges[0]["publication_suspended"] = suspended
        if not same_group:
            edges[1]["edge_group_id"] = "group-two"
        before = runtime.reconcile(config, receipt, kube)
        config.update(generation=3, expectedPreviousGeneration=2, expectedPreviousDigest=before["digest"],
                      artifactScope=runtime.RETIRE_EDGE)
        del edges[0]
        del state["pod", "test-tenant", "sandbox"]
        writes.clear()
        return config, receipt, state, writes, kube

    def test_retirement_narrows_only_one_grant_even_if_a_pinned_workload_has_ended(self):
        config, receipt, state, writes, kube = self.suspended_edge()
        self.assertTrue(runtime.reconcile(config, receipt, kube)["verified"])
        self.assertEqual([r["kind"] for r in writes], ["Role", "ConfigMap"])
        self.assertEqual(writes[0]["rules"][0]["resourceNames"], ["public-b"])
        # A new read of the same declaration must not restore a removed grant.
        writes.clear()
        runtime.reconcile(config, receipt, kube)
        self.assertEqual([r["kind"] for r in writes], ["ConfigMap"])

    def test_retirement_requires_previous_suspension_and_unchanged_peer_and_targets(self):
        for opt in (dict(suspended=False), dict(same_group=False), "executor", "namespace", "peer", "role", "live"):
            config, receipt, state, writes, kube = self.suspended_edge(**opt if isinstance(opt, dict) else {})
            if opt == "executor":
                config["runtime"]["node_executors"][0]["target"]["user"] = "someone"
            elif opt == "namespace":
                config["tenantNamespaces"].append("other-tenant")
            elif opt == "peer":
                config["runtime"]["required_edges"][0]["public_address"] = "192.0.2.3"
            elif opt == "role":
                state["role", "test-system", "managed-ssh-public-binding"]["rules"][0]["verbs"].append("delete")
            elif opt == "live":
                state["configmap", "test-system", "test-runtime"]["data"]["runtime.json"] = "{}"
            with self.subTest(opt), self.assertRaises(ValueError):
                runtime.reconcile(config, receipt, kube)
            self.assertEqual(writes, [])

    def test_unconfirmed_revocation_cannot_publish_or_expand_permissions_on_recovery(self):
        config, receipt, state, writes, kube = self.suspended_edge()
        def partial(args, value=None):
            if value and value["kind"] == "ConfigMap":
                raise RuntimeError("interrupted after grant reduction")
            return kube(args, value)

        with self.assertRaisesRegex(RuntimeError, "interrupted"):
            runtime.reconcile(config, receipt, partial)
        self.assertEqual([x["kind"] for x in writes], ["Role"])
        runtime.reconcile(config, receipt, kube)
        self.assertEqual([x["kind"] for x in writes], ["Role", "ConfigMap"])

    def test_general_release_never_reenrolls_local_targets_or_rewrites_grants(self):
        config, receipt, state, writes, kube = self.general_upgrade()
        del state["pod", "test-tenant", "sandbox"]
        original = copy.deepcopy(state)
        result = runtime.reconcile(config, receipt, kube)
        self.assertEqual(result["image"], receipt["image"])
        self.assertEqual(len(writes), 1)
        changed = [k for k in state if original[k] != state[k]]
        self.assertEqual(changed, [("configmap", "test-system", "test-runtime")])
        self.assertEqual(runtime.reconcile(config, receipt, kube), result)

    def test_general_release_needs_existing_config_and_all_scoped_permissions(self):
        for missing in (("configmap", "test-system", "test-runtime"),
                        ("rolebinding", "test-tenant", "managed-ssh-controller")):
            config, receipt, state, writes, kube = self.general_upgrade()
            del state[missing]
            with self.subTest(missing=missing), self.assertRaises(ValueError):
                runtime.reconcile(config, receipt, kube)
            self.assertEqual(writes, [])

    def test_general_release_refuses_policy_enrollment_and_local_artifact_changes(self):
        config, receipt, state, writes, kube = self.general_upgrade()
        for field in ("tenantNamespaces", "node_executors", "local_node_releases", "rollback_retention_seconds",
                      "artifactScope", "expectedPreviousDigest", "releases"):
            desired = copy.deepcopy(config)
            if field == "tenantNamespaces":
                desired[field].append("other")
            elif field == "node_executors":
                desired["runtime"][field][0]["target"]["pod_uid"] = "other"
            elif field == "local_node_releases":
                desired["runtime"][field] = desired["runtime"]["releases"]
            elif field == "rollback_retention_seconds":
                desired["runtime"][field] += 1
            elif field == "releases":
                desired["runtime"][field] = desired["runtime"]["local_node_releases"]
            else:
                desired[field] = "sha256:" + "0"*64
            with self.subTest(field=field), self.assertRaises(ValueError):
                runtime.reconcile(desired, receipt, kube)
            self.assertEqual(writes, [])
        state["role", "test-tenant", "managed-ssh-controller"]["rules"] = []
        with self.assertRaisesRegex(ValueError, "drifted"):
            runtime.reconcile(config, receipt, kube)
        self.assertEqual(writes, [])

    def test_general_runtime_preflights_external_targets_and_live_config(self):
        config, receipt, state, writes, kube = self.general_upgrade(local=False)
        del state["pod", "test-tenant", "sandbox"]
        with self.assertRaisesRegex(ValueError, "missing"):
            runtime.reconcile(config, receipt, kube)
        state["configmap", "test-system", "test-runtime"]["data"]["runtime.json"] = "{}"
        with self.assertRaisesRegex(ValueError, "live runtime differs"):
            runtime.reconcile(config, receipt, kube)
        self.assertEqual(writes, [])

    def test_different_secrets_cannot_share_the_same_gateway_leaf(self):
        config, receipt, state, writes, kube = self.node_fixture(previous=True)
        receipt["checks"].append("direct-runtime-api-outage-60s")
        config["artifactReceiptDigest"] = runtime.digest(receipt)
        enrollment = copy.deepcopy(config["runtime"]["node_executors"][0])
        enrollment["target"].update(app_id="app-b", pod_name="sandbox-b", pod_uid="pod-uid-b")
        enrollment["tls_secret"] = "ssh-fixture-gateway-b"
        config["runtime"]["node_executors"].append(enrollment)
        second_pod = copy.deepcopy(state["pod", "test-tenant", "sandbox"])
        second_pod["metadata"].update(name="sandbox-b", uid="pod-uid-b")
        second_pod["metadata"]["labels"]["fugue.pro/app-id"] = "app-b"
        state["pod", "test-tenant", "sandbox-b"] = second_pod
        second_secret = copy.deepcopy(state["secret", "test-ssh", "ssh-fixture-gateway"])
        second_secret["metadata"]["name"] = enrollment["tls_secret"]
        state["secret", "test-ssh", enrollment["tls_secret"]] = second_secret
        with self.assertRaisesRegex(ValueError, "leaf reused across targets"):
            runtime.reconcile(config, receipt, kube)
        self.assertEqual(writes, [])

    def test_runtime_identity_accepts_location_ids_and_rejects_invalid_types(self):
        config,receipt,state,writes,kube=self.fixture()
        config['runtime']['runtime_ids']=['runtime_managed_shared_loc_country-zz_ab12cd34']
        self.assertTrue(runtime.reconcile(config,receipt,kube)['verified'])
        for identifier in [None, 1, 'runtime_wrong/path', 'runtime_has space']:
            config['runtime']['runtime_ids']=[identifier]
            with self.assertRaises(ValueError):
                runtime.validate(config,receipt)

    def test_artifact_provenance_requires_exact_main_run_and_successful_job(self):
        config,receipt,state,writes,kube=self.fixture()
        run={'head_sha':config['artifactSourceCommit'],'event':'push','head_branch':'main','path':'.github/workflows/ci.yml','repository':{'full_name':'example/platform'}}
        job={'name':'managed_ssh_artifact','status':'completed','conclusion':'success'}
        paths=[]
        def request(path):
            paths.append(path)
            if '/jobs?' not in path:return run
            return {'jobs':[{'name':'other'}]*100 if path.endswith('page=1') else [job]}
        self.assertTrue(runtime.verify_artifact_run(config,'example/platform','test-token',request)['verified'])
        self.assertTrue(paths[-1].endswith('page=2'))
        for field,value in [('head_sha','d'*40),('event','pull_request'),('head_branch','feature'),('path','other.yml')]:
            previous=run[field]
            run[field]=value
            with self.assertRaises(ValueError):runtime.verify_artifact_run(config,'example/platform','test-token',request)
            run[field]=previous
        job['conclusion']='failure'
        with self.assertRaises(ValueError):runtime.verify_artifact_run(config,'example/platform','test-token',request)

    def test_foreign_resource_rejects_before_any_writes(self):
        config,receipt,state,writes,kube=self.fixture()
        state[('role','test-tenant','managed-ssh-controller')]={'metadata':{'labels':{'app.kubernetes.io/managed-by':'another-owner'},'resourceVersion':'1'}}
        with self.assertRaises(ValueError):
            runtime.reconcile(config,receipt,kube)
        self.assertEqual(writes,[])

    def test_rejects_implicit_privilege_expansion_and_stale_configuration(self):
        config,receipt,state,writes,kube=self.fixture()
        for change in ['tenant','egress','source','image']:
            candidate=copy.deepcopy(config)
            if change=='tenant':candidate['tenantNamespaces']=['kube-system']
            if change=='egress':candidate['runtime']['api_servers'][0]['cidr']='0.0.0.0/0'
            if change=='source':candidate['artifactSourceCommit']='d'*40
            if change=='image':candidate['runtime']['releases']['amd64']['image']='registry.example/ssh:latest'
            with self.assertRaises(ValueError):runtime.validate(candidate,receipt)
        runtime.reconcile(config,receipt,kube)
        candidate=copy.deepcopy(config)
        candidate['runtime']['rollback_retention_seconds']=3600
        with self.assertRaises(ValueError):runtime.reconcile(candidate,receipt,kube)
        candidate.update(generation=2,expectedPreviousGeneration=1,expectedPreviousDigest=runtime.digest(config))
        self.assertTrue(runtime.reconcile(candidate,receipt,kube)['verified'])


if __name__=='__main__':
    unittest.main()
