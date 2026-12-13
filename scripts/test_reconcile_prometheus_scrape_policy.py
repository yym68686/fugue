import json
from pathlib import Path
import re
import unittest
from unittest.mock import patch
from scripts.reconcile_prometheus_scrape_policy import additional_scrapes, project, verify_queries, public_dns_targets_match, lifecycle_rules, lifecycle_rule_path, LIFECYCLE_RULE_PATH
from scripts.reconcile_prometheus_scrape_policy import managed_rule_path, traffic_rules, TRAFFIC_RULE_PATH, verify_etcd_direct_cutover
from scripts.reconcile_prometheus_scrape_policy import CADVISOR_DROP_BEGIN, CADVISOR_PROXY_JOB, cadvisor_direct_nodes, cadvisor_proxy_selection, restore_failed_cadvisor_cutover, verify_cadvisor_direct_cutover
from scripts.reconcile_prometheus_scrape_policy import previous_cadvisor_selection
from scripts.reconcile_prometheus_scrape_policy import KUBELET_DEDUP_BEGIN, KUBELET_DROP_BEGIN, KUBELET_PROXY_JOB, kubelet_direct_nodes, kubelet_proxy_selection, previous_kubelet_dedup_selection, previous_kubelet_selection, restore_failed_cutover, verify_kubelet_direct_cutover
from scripts.reconcile_prometheus_scrape_policy import NODE_HEALTH_DROP_BEGIN, drop_unready_or_blocked_nodes, node_proxy_health_selection


class ScrapePolicyTest(unittest.TestCase):
    def test_cadvisor_gate_is_exact_idempotent_and_reversible(self):
        original = (
            "scrape_configs:\n  - job_name: fugue-kubernetes-nodes\n    other: true\n"
            "  - job_name: fugue-kubernetes-cadvisor\n    relabel_configs:\n"
            "      - target_label: __metrics_path__\n"
            "        replacement: /api/v1/nodes/$1/proxy/metrics/cadvisor\n"
            "  - job_name: unrelated\n"
        )
        uid = "11111111-1111-1111-1111-111111111111"
        nodes = cadvisor_direct_nodes({"cadvisorDirectNodes": [{"name": "node.one", "uid": uid}]})
        selected = cadvisor_proxy_selection(original, nodes)
        self.assertEqual(selected.count(CADVISOR_DROP_BEGIN), 1)
        self.assertIn('regex: "node[.]one"\n        action: drop\n', selected)
        self.assertEqual(cadvisor_proxy_selection(selected, nodes), selected)
        self.assertEqual(previous_cadvisor_selection(selected), {"node.one"})
        expanded = cadvisor_proxy_selection(selected, {"node.one": uid, "node.two": uid})
        self.assertEqual(previous_cadvisor_selection(expanded) - previous_cadvisor_selection(selected), {"node.two"})
        self.assertEqual(previous_cadvisor_selection(original), set())
        with self.assertRaises(ValueError):
            previous_cadvisor_selection(selected.replace("node[.]one", "node.one"))
        self.assertEqual(cadvisor_proxy_selection(selected, {}), original)
        with self.assertRaisesRegex(ValueError, "predecessor"):
            cadvisor_proxy_selection(original.replace("proxy/metrics/cadvisor", "proxy/metrics"), nodes)
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            cadvisor_proxy_selection(original + CADVISOR_DROP_BEGIN, nodes)
        for entries in [[{"name": "node.(a|b)", "uid": uid}], [{"name": "node", "uid": ""}], [{"name": "node", "uid": uid}] * 2]:
            with self.assertRaises(ValueError):
                cadvisor_direct_nodes({"cadvisorDirectNodes": entries})

    def test_cadvisor_checks_exact_incarnation_and_series_then_actual_withdrawal(self):
        scope = "scripts.reconcile_prometheus_scrape_policy."
        uid = "11111111-1111-1111-1111-111111111111"

        def check(*, actual_uid=uid, freshness=True, full_series=True, stable=True, loaded=False, old_proxy=True, required=()):
            def sample(expr):
                if "min_over_time" in expr:
                    self.assertIn('[10m])==1', expr)
                    self.assertIn('count_over_time(', expr)
                    self.assertIn('[10m])>=9', expr)
                    self.assertIn('transport="direct_mtls"', expr)
                    return [{}] if stable else []
                if "label_replace" not in expr:
                    return [{}] if freshness else []
                self.assertIn('and ignoring(job,transport)', expr)
                self.assertIn('fugue_verify_metric", "$1", "__name__"', expr)
                self.assertIn('count(label_replace(last_over_time', expr)
                self.assertIn('transport="direct_mtls"}[135s]', expr)
                self.assertTrue(expr.endswith(" > 0"))
                return [{"metric": {}, "value": [0, "12"]}] if full_series else []
            node = {"kind": "Node", "metadata": {"name": "node", "uid": actual_uid}, "status": {"conditions": [{"type": "Ready", "status": "True"}]}}
            targets = [{"scrapePool": CADVISOR_PROXY_JOB, "labels": {"node": "another-node"}}]
            if old_proxy:
                targets.append({"scrapePool": CADVISOR_PROXY_JOB, "labels": {"node": "node"}})
            with patch(scope + "run", side_effect=[json.dumps(node), json.dumps({"status": "success", "data": {"activeTargets": targets}})]), \
                 patch(scope + "query_prometheus", side_effect=lambda _, expr: sample(expr)) as query:
                verify_cadvisor_direct_cutover("/proxy", ["kubectl"], {"node": uid}, loaded=loaded, require_comparator=required)
            return [call.args[1] for call in query.call_args_list]

        self.assertTrue(any("label_replace" in expr for expr in check()))
        self.assertTrue(any("min_over_time" in expr for expr in check(required={"node"})))
        self.assertTrue(all("min_over_time" not in expr for expr in check(stable=False)))
        self.assertTrue(all("label_replace" not in expr for expr in check(loaded=True, old_proxy=False)))
        for options, reason in [({"actual_uid": "replacement"}, "node incarnation"), ({"freshness": False}, "fresh direct"), ({"full_series": False}, "does not cover"), ({"required": {"node"}, "stable": False}, "10-minute health window"), ({"loaded": True}, "active proxy target"), ({"required": {"node"}, "old_proxy": False}, "proxy comparator")]:
            with self.assertRaisesRegex(RuntimeError, reason):
                check(**options)

    def test_cadvisor_rollback_does_not_overwrite_a_concurrent_publication(self):
        scope = "scripts.reconcile_prometheus_scrape_policy."
        predecessor = {"metadata": {"uid": "x", "resourceVersion": "4"}, "data": {"prometheus.yml": "old"}}
        candidate = {"prometheus.yml": "candidate"}
        policy = {"configMap": "fixture"}
        live = {"metadata": {"uid": "x", "resourceVersion": "5"}, "data": candidate}
        with patch(scope + "run", side_effect=[json.dumps(live), ""]) as run:
            restore_failed_cadvisor_cutover(["kubectl"], policy, predecessor, candidate, [], {})
            patch_body = json.loads(run.call_args.args[1])
            self.assertEqual(patch_body[0], {"op": "test", "path": "/metadata/resourceVersion", "value": "5"})
            self.assertEqual(patch_body[1]["value"], predecessor["data"])
        for conflict in [dict(live, data={"prometheus.yml": "another publication"}), dict(live, metadata={"uid": "replacement", "resourceVersion": "5"})]:
            with patch(scope + "run", return_value=json.dumps(conflict)) as run:
                with self.assertRaisesRegex(RuntimeError, "rollback refused"):
                    restore_failed_cadvisor_cutover(["kubectl"], policy, predecessor, candidate, [], {})
                run.assert_called_once()

    def test_etcd_retirement_checks_member_and_series_identity_not_counts(self):
        scope = "scripts.reconcile_prometheus_scrape_policy."
        old = "scrape_configs:\n  - job_name: fugue-etcd\n"
        inventory = json.dumps({"items": [{"metadata": {"name": node}} for node in ("member-a", "member-b")]})
        candidate = {"etcdDirectCutover": True}

        def sample(node, **labels):
            return {"metric": {"node": node, **labels}}

        def check(*, omit_member=False, wrong_family=False, missing_name=False, previous=old):
            def query(proxy, expr):
                self.assertEqual(proxy, "/proxy")
                self.assertIn("< 90" if "label_replace" not in expr else "<90", expr)
                direct = "direct_mtls" in expr
                if "label_replace" not in expr:
                    return [sample("member-a")] + ([] if omit_member and direct else [sample("member-b")])
                return [sample("member-a", fugue_verify_metric="etcd_metric_a", series="first"), sample("member-b", fugue_verify_metric="" if direct and missing_name else "etcd_metric_c" if direct and wrong_family else "etcd_metric_b", series="second")]
            with patch(scope + "run", return_value=inventory), patch(scope + "query_prometheus", side_effect=query):
                verify_etcd_direct_cutover("/proxy", ["kubectl"], candidate, previous)

        check()
        check(previous="scrape_configs:\n  - job_name: different-job\n")
        with self.assertRaisesRegex(RuntimeError, "current member inventory"):
            check(omit_member=True)
        with self.assertRaisesRegex(RuntimeError, "does not cover"):
            check(wrong_family=True)
        with self.assertRaisesRegex(RuntimeError, "missing its series"):
            check(missing_name=True)
        with patch(scope + "run") as run:
            verify_etcd_direct_cutover("/proxy", ["kubectl"], {"additionalScrapeConfigs": [{"job_name": "fugue-etcd"}]}, old)
            run.assert_not_called()
        with self.assertRaisesRegex(ValueError, "explicit direct cutover"):
            verify_etcd_direct_cutover("/proxy", ["kubectl"], {}, old)
        with self.assertRaisesRegex(ValueError, "legacy job"):
            verify_etcd_direct_cutover("/proxy", ["kubectl"], {**candidate, "additionalScrapeConfigs": [{"job_name": "fugue-etcd"}]}, old)

    def test_heartbeat_runtime_verification_happens_after_worker_deploy(self):
        from scripts.verify_observation_heartbeat_standby import HEARTBEAT_JOB, HEARTBEAT_SCRAPE

        policy = json.loads(Path("deploy/environments/production/observability/scrape-policy.json").read_text())
        job, = [entry for entry in policy["additionalScrapeConfigs"] if entry["job_name"] == HEARTBEAT_JOB]
        self.assertEqual(job["metrics_path"], "/heartbeat-retention/metrics")
        self.assertTrue(all(HEARTBEAT_JOB not in query for query in policy["verificationQueries"]))
        self.assertIn(f'up{{job="{HEARTBEAT_JOB}"}} == 1', HEARTBEAT_SCRAPE)
        self.assertIn("storage_available", HEARTBEAT_SCRAPE)
        self.assertIn("timestamp(", HEARTBEAT_SCRAPE)

    def test_only_managed_rule_paths_can_change_without_a_scrape_cutover(self):
        from scripts.reconcile_prometheus_scrape_policy import BACKUP_RULE_PATH, without_managed_rules
        for loaded in (True, False):
            with self.subTest(loaded=loaded):
                path = BACKUP_RULE_PATH.lstrip() if loaded else BACKUP_RULE_PATH
                before = "rule_files:\n- /unmanaged.yml\nscrape_configs:\n- job_name: existing\n"
                added = before.replace("rule_files:\n", "rule_files:\n" + path)
                self.assertEqual(without_managed_rules(added, loaded=loaded), before)
                for change in ("existing", "unmanaged"):
                    self.assertNotEqual(without_managed_rules(added.replace(change, "other"), loaded=loaded), before)
                with self.assertRaises(ValueError):
                    without_managed_rules(before + path, loaded=loaded)
                with self.assertRaises(ValueError):
                    without_managed_rules(added.replace(path, path + path), loaded=loaded)

    def test_rules_reload_verifies_live_scrapes_and_rules_without_repeating_cutover(self):
        from scripts import reconcile_prometheus_scrape_policy as policy
        before = "rule_files:\n- /external.yml\nscrape_configs:\n- job_name: existing\n"
        added = before.replace("rule_files:\n", "rule_files:\n" + policy.BACKUP_RULE_PATH.lstrip())
        config = dict(namespace="system", container="prometheus", configPath="/etc/prometheus/prometheus.yml",
                      componentPorts=["existing"], publicDNSTargets={"required": True})
        files = {policy.TRAFFIC_RULE_FILE: (None, ""), policy.BACKUP_RULE_FILE: ("rules", "")}
        groups = [dict(name="fugue-backup-freshness", rules=[dict(name="FugueBackupScheduleBlocked"),
                                                         dict(name="FugueBackupSuccessOverdue")])]

        def run(args):
            if args[-1].endswith("/api/v1/rules"):
                return json.dumps({"data": {"groups": groups}})
            return "rules"

        def verify():
            policy.verify_applied_policy([], config, [{"metadata": {"name": "pod"}}], added, files,
                                         None, {"node": "uid"}, loaded_before={"pod": before})

        with patch.object(policy, "wait_for_prometheus_projection"), patch.object(policy, "run", run), \
             patch.object(policy, "reload_prometheus"), patch.object(policy, "read_loaded_config", return_value=added) as loaded, \
             patch.object(policy, "verify_cadvisor_direct_cutover") as cutover:
            verify()
            cutover.assert_not_called()
            groups.clear()
            with self.assertRaisesRegex(RuntimeError, "freshness alerts"):
                verify()
            loaded.return_value = added + "- job_name: unexpected\n"
            with self.assertRaisesRegex(RuntimeError, "scrape configuration changed"):
                verify()

    def test_backup_freshness_rules_share_chart_source_and_are_reversible(self):
        from scripts.reconcile_prometheus_scrape_policy import backup_rules, BACKUP_RULE_PATH
        policy = json.loads(Path("deploy/environments/production/observability/scrape-policy.json").read_text())
        rules = backup_rules(policy)
        self.assertIn("alert: FugueBackupScheduleBlocked", rules)
        self.assertIn("alert: FugueBackupSuccessOverdue", rules)
        original = "rule_files:\n" + LIFECYCLE_RULE_PATH + TRAFFIC_RULE_PATH
        added = managed_rule_path(original, BACKUP_RULE_PATH, rules)
        self.assertEqual(added, managed_rule_path(added, BACKUP_RULE_PATH, rules))
        self.assertEqual(original, managed_rule_path(added, BACKUP_RULE_PATH, backup_rules({})))
        with self.assertRaises(ValueError):
            backup_rules({"backupFreshnessAlerts": "false"})

    def test_publication_alert_shares_chart_rule_and_is_reversible(self):
        policy = json.loads(Path("deploy/environments/production/observability/scrape-policy.json").read_text())
        rules = traffic_rules(policy)
        self.assertIn("alert: FugueTrafficPublicationTimedOut", rules)
        self.assertIn("increase(fugue_traffic_publication_timeouts_total[10m])", rules)
        original = "rule_files:\n" + LIFECYCLE_RULE_PATH + "  - /etc/prometheus/unrelated.yml\n"
        added = managed_rule_path(original, TRAFFIC_RULE_PATH, rules)
        self.assertEqual(added, managed_rule_path(added, TRAFFIC_RULE_PATH, rules))
        self.assertEqual(original, managed_rule_path(added, TRAFFIC_RULE_PATH, traffic_rules({})))
        with self.assertRaises(ValueError):
            traffic_rules({"trafficPublicationAlerts": "false"})
        with self.assertRaises(ValueError):
            managed_rule_path(added + TRAFFIC_RULE_PATH, TRAFFIC_RULE_PATH, rules)

    def test_lifecycle_rules_are_owned_idempotent_and_do_not_replace_existing_rules(self):
        policy = {'storageLifecycleAlerts': {'version': 1, 'enabled': True}}
        original = 'rule_files:\n  - /etc/prometheus/original.yml\nalerting:\n  alertmanagers: []\n'
        added = lifecycle_rule_path(original, policy)
        self.assertEqual(added.count(LIFECYCLE_RULE_PATH), 1)
        self.assertEqual(lifecycle_rule_path(added, policy), added)
        self.assertEqual(lifecycle_rule_path(added, {}), original)
        rules = json.loads(lifecycle_rules(policy).split('\n', 1)[1])['groups'][0]['rules']
        self.assertEqual(len(rules), 6)
        self.assertEqual(len({rule['alert'] for rule in rules}), 6)
        for rule in rules:
            if rule['alert'].startswith('FugueStorageVolumeFree'):
                self.assertIn('persistentvolumeclaim', rule['expr'])
                self.assertIn('fugue_storage_lifecycle_audit_enabled', rule['expr'])
        with self.assertRaises(ValueError):
            lifecycle_rule_path('rule_files: []\n', policy)
        with self.assertRaises(ValueError):
            lifecycle_rules({'storageLifecycleAlerts': {'version': 1, 'enabled': 'true'}})

    def test_public_dns_verification_rejects_old_or_missing_backends(self):
        check = {"job": "public-dns", "serviceNamePattern": "dns-public-[a-z]+"}
        services = [{"metadata": {"name": name}} for name in ("dns-public-east", "dns-public-west")]
        endpoints = [{"metadata": service["metadata"], "subsets": [{"addresses": [{"targetRef": {"kind": "Pod", "name": pod}}]}]}
                     for service, pod in zip(services, ("east-slot-b", "west-slot-a"))]
        targets = [{"health": "up", "labels": {"job": "public-dns", "service": service["metadata"]["name"], "pod": pod}}
                   for service, pod in zip(services, ("east-slot-b", "west-slot-a"))]
        self.assertTrue(public_dns_targets_match(services, endpoints, targets, check))
        self.assertFalse(public_dns_targets_match(services, endpoints, targets[:1], check))
        endpoints[0]["subsets"][0]["addresses"][0]["targetRef"]["name"] = "east-slot-c"
        self.assertFalse(public_dns_targets_match(services, endpoints, targets, check))
        targets[0]["labels"]["pod"] = "east-slot-c"
        self.assertTrue(public_dns_targets_match(services, endpoints, targets, check))
        targets[0]["health"] = "down"
        self.assertFalse(public_dns_targets_match(services, endpoints, targets, check))
        self.assertFalse(public_dns_targets_match([], [], [], check))

    def test_public_dns_discovery_follows_service_backends(self):
        policy = json.loads(Path("deploy/environments/production/observability/scrape-policy.json").read_text())
        job = next(job for job in policy["additionalScrapeConfigs"] if job["job_name"] == "fugue-public-dns")
        self.assertEqual(job["kubernetes_sd_configs"][0]["role"], "endpoints")
        self.assertNotIn("static_configs", job)
        gates = [rule for rule in job["relabel_configs"] if rule.get("action") == "keep"]

        def included(service, owner="fugue-dns-transport", container="dns", port="http", protocol="TCP"):
            labels = {"__meta_kubernetes_service_name": service, "__meta_kubernetes_service_label_app_kubernetes_io_managed_by": owner, "__meta_kubernetes_pod_container_name": container, "__meta_kubernetes_pod_container_port_name": port, "__meta_kubernetes_pod_container_port_protocol": protocol}
            return all(re.fullmatch(rule["regex"], ";".join(labels.get(key, "") for key in rule["source_labels"])) for rule in gates)

        # Public identity is the Service, not a country, slot, or Pod name.
        # Endpoints discovery includes the selected Pod's extra HTTP port.
        self.assertTrue(included("fugue-dns-public-pool-one"))
        self.assertTrue(included("fugue-dns-public-pool-two", port="health"))
        self.assertFalse(included("fugue-dns-transport-pool-one"))
        self.assertFalse(included("fugue-dns-public-pool-one", owner="unrelated"))
        self.assertFalse(included("fugue-dns-public-pool-one", container="sidecar"))
        self.assertFalse(included("fugue-dns-public-pool-one", port="dns-udp", protocol="UDP"))
        self.assertFalse(included("fugue-dns-public-pool-one", port="dns-tcp"))
        labels = {r["target_label"]: r for r in job["relabel_configs"] if "target_label" in r}
        self.assertEqual(labels["service"]["source_labels"], ["__meta_kubernetes_service_name"])
        self.assertEqual(labels["pod"]["source_labels"], ["__meta_kubernetes_pod_name"])
        self.assertEqual(labels["serving_role"]["replacement"], "public")

    def test_verification_does_not_accept_absent_metrics(self):
        with patch("scripts.reconcile_prometheus_scrape_policy.query_prometheus", return_value=[]), \
             patch("scripts.reconcile_prometheus_scrape_policy.time.monotonic", side_effect=[0, 121]):
            with self.assertRaisesRegex(RuntimeError, "metric verification failed"):
                verify_queries("/proxy", ["up{job=\"storage\"} == 1"])

    def test_verification_waits_for_all_predicates_together(self):
        with patch("scripts.reconcile_prometheus_scrape_policy.query_prometheus", side_effect=[[{"value": [1, "1"]}], [], [], [{"value": [2, "1"]}], [{"value": [3, "1"]}], [{"value": [3, "1"]}]]) as query, \
             patch("scripts.reconcile_prometheus_scrape_policy.time.sleep") as sleep:
            verify_queries("/proxy", ["healthy", "fresh"])
            self.assertEqual(query.call_count, 6)
            self.assertEqual(sleep.call_count, 2)

    def test_additional_job_lifecycle_preserves_unrelated_configuration(self):
        original = '''global:
  scrape_interval: 30s
scrape_configs:
  - job_name: unrelated
    static_configs: [{targets: ["localhost:9090"]}]
remote_write:
  - url: http://metrics.example.test/api/v1/write
'''
        policy = {"additionalScrapeConfigs": [{"job_name": "node-storage", "scrape_interval": "30s"}]}
        added = additional_scrapes(original, policy)
        self.assertEqual(added, additional_scrapes(added, policy))
        self.assertLess(added.index("job_name: node-storage"), added.index("remote_write:"))
        changed = additional_scrapes(added, {"additionalScrapeConfigs": [{"job_name": "node-storage", "scrape_interval": "60s"}]})
        self.assertIn('scrape_interval: "60s"', changed)
        self.assertEqual(original, additional_scrapes(changed, {"additionalScrapeConfigs": []}))

    def test_conflicting_jobs_and_broken_ownership_fail_closed(self):
        for name in ['node-storage', '"node-storage"', "'node-storage'"]:
            with self.assertRaises(ValueError):
                additional_scrapes("scrape_configs:\n  - job_name: " + name + "\n", {"additionalScrapeConfigs": [{"job_name": "node-storage"}]})
        for jobs in [[{"job_name": "same"}, {"job_name": "same"}], [{"job_name": "bad\nname"}], "invalid"]:
            with self.assertRaises(ValueError):
                additional_scrapes("scrape_configs:\n", {"additionalScrapeConfigs": jobs})
        with self.assertRaises(ValueError):
            additional_scrapes("scrape_configs:\n  # BEGIN Fugue additional scrape configs\n", {})

    def test_exact_component_port_contract_and_idempotence(self):
        policy = json.loads(Path("deploy/environments/production/observability/scrape-policy.json").read_text())
        old = '''rule_files:
  - /etc/prometheus/existing.yml
scrape_configs:
  - job_name: fugue-control-plane-pods
    relabel_configs:
      - source_labels: [__meta_kubernetes_pod_label_app_kubernetes_io_component]
        regex: "api|dns"
        action: keep
      - source_labels: [__meta_kubernetes_pod_container_port_name]
        regex: "http|health|metrics"
        action: keep
      - target_label: namespace
        replacement: fugue-system
  - job_name: fugue-kubernetes-nodes
    relabel_configs:
      - target_label: __metrics_path__
        replacement: /api/v1/nodes/$1/proxy/metrics
  - job_name: fugue-kubernetes-cadvisor
    relabel_configs:
      - target_label: __metrics_path__
        replacement: /api/v1/nodes/$1/proxy/metrics/cadvisor
  - job_name: unrelated
    metrics_path: /custom
'''
        new = project(old, policy)
        self.assertEqual(project(new, policy), new)
        self.assertIn("job_name: unrelated\n    metrics_path: /custom", new)
        regex = "|".join(policy["componentPorts"])
        for target in ["api;metrics", "dns-country-de;http", "edge-country-de-worker-a;health", "edge-worker-b;health"]:
            self.assertIsNotNone(re.fullmatch(regex, target), target)
        for target in ["api;http", "caddy;https-slot", "tenant-app;metrics", "dns;dns-udp", "edge-worker-a;https-slot"]:
            self.assertIsNone(re.fullmatch(regex, target), target)



    def test_kubelet_gate_and_dedup_are_exact_idempotent_reversible_and_disjoint(self):
        original = (
            "scrape_configs:\n  - job_name: fugue-kubernetes-nodes\n    relabel_configs:\n"
            "      - target_label: __metrics_path__\n"
            "        replacement: /api/v1/nodes/$1/proxy/metrics\n"
            "  - job_name: unrelated\n"
        )
        uid = "11111111-1111-1111-1111-111111111111"
        drop_nodes, dedup_nodes = kubelet_direct_nodes({"kubeletDirectNodes": [{"name": "worker.one", "uid": uid}], "kubeletDirectDedupNodes": [{"name": "server.one", "uid": uid}]})
        selected = kubelet_proxy_selection(original, drop_nodes, dedup_nodes)
        self.assertEqual(selected.count(KUBELET_DROP_BEGIN), 1)
        self.assertEqual(selected.count(KUBELET_DEDUP_BEGIN), 1)
        self.assertIn('regex: "worker[.]one"\n        action: drop\n', selected)
        self.assertIn('source_labels: [node, __name__]\n        regex: "(?:server[.]one);', selected)
        self.assertEqual(kubelet_proxy_selection(selected, drop_nodes, dedup_nodes), selected)
        self.assertEqual(previous_kubelet_selection(selected), {"worker.one"})
        self.assertEqual(previous_kubelet_dedup_selection(selected), {"server.one"})
        self.assertEqual(kubelet_proxy_selection(selected, {}, {}), original)
        with self.assertRaisesRegex(ValueError, "disjoint"):
            kubelet_direct_nodes({"kubeletDirectNodes": [{"name": "node.one", "uid": uid}], "kubeletDirectDedupNodes": [{"name": "node.one", "uid": uid}]})
        with self.assertRaisesRegex(ValueError, "predecessor"):
            kubelet_proxy_selection(original.replace("proxy/metrics", "proxy/other"), drop_nodes, {})

    def test_kubelet_checks_incarnation_series_and_rollback(self):
        scope = "scripts.reconcile_prometheus_scrape_policy."
        uid = "11111111-1111-1111-1111-111111111111"

        def check(*, actual_uid=uid, freshness=True, full_series=True, stable=True, loaded=False, drop_proxy=True, dedup_proxy=True, required=(), already_deduped=()):
            def sample(expr):
                if "min_over_time" in expr:
                    return [{}] if stable else []
                if "label_replace" not in expr:
                    return [{}] if freshness else []
                return [{"metric": {}, "value": [0, "12"]}] if full_series else []
            nodes = [{"kind": "Node", "metadata": {"name": "server.one", "uid": actual_uid}, "status": {"conditions": [{"type": "Ready", "status": "True"}]}}, {"kind": "Node", "metadata": {"name": "worker.one", "uid": actual_uid}, "status": {"conditions": [{"type": "Ready", "status": "True"}]}}]
            targets = [{"scrapePool": KUBELET_PROXY_JOB, "labels": {"node": "another-node"}}]
            if drop_proxy:
                targets.append({"scrapePool": KUBELET_PROXY_JOB, "labels": {"node": "worker.one"}})
            if dedup_proxy:
                targets.append({"scrapePool": KUBELET_PROXY_JOB, "labels": {"node": "server.one"}})
            with patch(scope + "run", side_effect=[json.dumps({"kind": "List", "items": nodes}), json.dumps({"status": "success", "data": {"activeTargets": targets}})]), \
                 patch(scope + "query_prometheus", side_effect=lambda _, expr: sample(expr)):
                verify_kubelet_direct_cutover("/proxy", ["kubectl"], {"worker.one": uid}, {"server.one": uid}, loaded=loaded, require_comparator=required, already_deduped=already_deduped)

        check()
        check(drop_proxy=False, dedup_proxy=True, full_series=False, already_deduped={"server.one"})
        check(loaded=True, drop_proxy=False, dedup_proxy=True)
        for options, reason in [({"actual_uid": "replacement"}, "node incarnation"), ({"freshness": False}, "fresh direct"), ({"full_series": False}, "does not cover"), ({"required": {"worker.one"}, "stable": False}, "10-minute health window"), ({"loaded": True, "drop_proxy": True}, "still has an active proxy target"), ({"loaded": True, "drop_proxy": False, "dedup_proxy": False}, "lost its active proxy target")]:
            with self.assertRaisesRegex(RuntimeError, reason):
                check(**options)

        predecessor = {"metadata": {"uid": "x", "resourceVersion": "4"}, "data": {"prometheus.yml": "old"}}
        candidate = {"prometheus.yml": "candidate"}
        live = {"metadata": {"uid": "x", "resourceVersion": "5"}, "data": candidate}
        with patch(scope + "run", side_effect=[json.dumps(live), ""]) as run:
            restore_failed_cutover(["kubectl"], {"configMap": "fixture"}, predecessor, candidate, [], {}, {"pod": {"worker.one"}})
            self.assertEqual(json.loads(run.call_args.args[1])[0], {"op": "test", "path": "/metadata/resourceVersion", "value": "5"})


    def test_node_proxy_health_drop_is_idempotent_reversible_and_validated(self):
        original = (
            "scrape_configs:\n"
            "  - job_name: fugue-kubernetes-nodes\n"
            "    relabel_configs:\n"
            "      - target_label: __metrics_path__\n"
            "        replacement: /api/v1/nodes/$1/proxy/metrics\n"
            "  - job_name: fugue-kubernetes-cadvisor\n"
            "    relabel_configs:\n"
            "      - target_label: __metrics_path__\n"
            "        replacement: /api/v1/nodes/$1/proxy/metrics/cadvisor\n"
            "  - job_name: unrelated\n"
        )
        self.assertFalse(drop_unready_or_blocked_nodes({}))
        self.assertTrue(drop_unready_or_blocked_nodes({"dropUnreadyOrBlockedNodes": True}))
        with self.assertRaisesRegex(ValueError, "boolean"):
            drop_unready_or_blocked_nodes({"dropUnreadyOrBlockedNodes": "true"})
        enabled = node_proxy_health_selection(original, True)
        self.assertEqual(enabled.count(NODE_HEALTH_DROP_BEGIN), 2)
        self.assertIn("__meta_kubernetes_node_condition_ready", enabled)
        self.assertIn("__meta_kubernetes_node_label_fugue_io_node_health", enabled)
        self.assertIn("__meta_kubernetes_node_annotationpresent_fugue_io_edge_release_hold", enabled)
        self.assertEqual(node_proxy_health_selection(enabled, True), enabled)
        self.assertEqual(node_proxy_health_selection(enabled, False), original)


if __name__ == "__main__":
    unittest.main()
