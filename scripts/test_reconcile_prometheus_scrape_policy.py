import json
from pathlib import Path
import re
import unittest
from unittest.mock import patch
from scripts.reconcile_prometheus_scrape_policy import additional_scrapes, project, verify_queries, public_dns_targets_match, lifecycle_rules, lifecycle_rule_path, LIFECYCLE_RULE_PATH
from scripts.reconcile_prometheus_scrape_policy import managed_rule_path, traffic_rules, TRAFFIC_RULE_PATH, verify_etcd_direct_cutover


class ScrapePolicyTest(unittest.TestCase):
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
                return [
                    sample("member-a", fugue_verify_metric="etcd_metric_a", series="first"),
                    sample("member-b", fugue_verify_metric="" if direct and missing_name else
                           "etcd_metric_c" if direct and wrong_family else "etcd_metric_b", series="second"),
                ]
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
            verify_etcd_direct_cutover("/proxy", ["kubectl"], {
                "additionalScrapeConfigs": [{"job_name": "fugue-etcd"}],
            }, old)
            run.assert_not_called()
        with self.assertRaisesRegex(ValueError, "explicit direct cutover"):
            verify_etcd_direct_cutover("/proxy", ["kubectl"], {}, old)
        with self.assertRaisesRegex(ValueError, "legacy job"):
            verify_etcd_direct_cutover("/proxy", ["kubectl"], {
                **candidate, "additionalScrapeConfigs": [{"job_name": "fugue-etcd"}],
            }, old)

    def test_heartbeat_runtime_verification_happens_after_worker_deploy(self):
        from scripts.verify_observation_heartbeat_standby import HEARTBEAT_JOB, HEARTBEAT_SCRAPE

        policy = json.loads(Path("deploy/environments/production/observability/scrape-policy.json").read_text())
        job, = [entry for entry in policy["additionalScrapeConfigs"] if entry["job_name"] == HEARTBEAT_JOB]
        self.assertEqual(job["metrics_path"], "/heartbeat-retention/metrics")
        self.assertTrue(all(HEARTBEAT_JOB not in query for query in policy["verificationQueries"]))
        self.assertIn(f'up{{job="{HEARTBEAT_JOB}"}} == 1', HEARTBEAT_SCRAPE)
        self.assertIn("storage_available", HEARTBEAT_SCRAPE)
        self.assertIn("timestamp(", HEARTBEAT_SCRAPE)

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
            labels = {"__meta_kubernetes_service_name": service,
                      "__meta_kubernetes_service_label_app_kubernetes_io_managed_by": owner,
                      "__meta_kubernetes_pod_container_name": container,
                      "__meta_kubernetes_pod_container_port_name": port,
                      "__meta_kubernetes_pod_container_port_protocol": protocol}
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
        with patch("scripts.reconcile_prometheus_scrape_policy.query_prometheus", side_effect=[
                [{"value": [1, "1"]}], [], [], [{"value": [2, "1"]}],
                [{"value": [3, "1"]}], [{"value": [3, "1"]}]]) as query, \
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
                additional_scrapes("scrape_configs:\n  - job_name: " + name + "\n", {
                    "additionalScrapeConfigs": [{"job_name": "node-storage"}]})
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


if __name__ == "__main__":
    unittest.main()
