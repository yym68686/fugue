"""Reconcile explicit scrape policy and reload the existing process.

This independent configuration lane preserves the Pod and its TSDB. It does
not deploy component code or derive serving policy from observed health.
"""
import argparse
import json
import re
import subprocess
import time
from pathlib import Path
from urllib.parse import urlencode

MANAGED_BEGIN = "  # BEGIN Fugue additional scrape configs\n"
MANAGED_END = "  # END Fugue additional scrape configs\n"
LIFECYCLE_RULE_FILE = 'fugue-storage-lifecycle-rules.yml'
LIFECYCLE_RULE_PATH = '  - /etc/prometheus/fugue-storage-lifecycle-*.yml\n'
LIFECYCLE_RULE_OWNER = '# Managed Fugue storage lifecycle alerts v1\n'
TRAFFIC_RULE_FILE = 'fugue-traffic-publication-rules.yml'
TRAFFIC_RULE_PATH = '  - /etc/prometheus/fugue-traffic-publication-*.yml\n'
TRAFFIC_RULE_OWNER = '# Managed Fugue traffic publication alerts v1\n'
BACKUP_RULE_FILE = 'fugue-backup-freshness-rules.yml'
BACKUP_RULE_PATH = '  - /etc/prometheus/fugue-backup-freshness-*.yml\n'
BACKUP_RULE_OWNER = '# Managed Fugue backup freshness alerts v1\n'
ETCD_LEGACY_JOB = "fugue-etcd"
ETCD_DIRECT_JOB = "fugue-etcd-direct-canary"
CADVISOR_PROXY_JOB = "fugue-kubernetes-cadvisor"
CADVISOR_DIRECT_JOB = CADVISOR_PROXY_JOB + "-direct-canary"
CADVISOR_DROP_BEGIN = "      # BEGIN Fugue cAdvisor direct cutover\n"
CADVISOR_DROP_END = "      # END Fugue cAdvisor direct cutover\n"
CADVISOR_DROP_LABEL = "__meta_kubernetes_node_name"
KUBELET_PROXY_JOB = "fugue-kubernetes-nodes"
KUBELET_DIRECT_JOB = KUBELET_PROXY_JOB + "-direct-canary"
KUBELET_DROP_BEGIN = "      # BEGIN Fugue kubelet direct cutover\n"
KUBELET_DROP_END = "      # END Fugue kubelet direct cutover\n"
KUBELET_DEDUP_BEGIN = "      # BEGIN Fugue kubelet direct dedup\n"
KUBELET_DEDUP_END = "      # END Fugue kubelet direct dedup\n"
KUBELET_ALLOWLIST_REGEX = "kubelet_.*|process_cpu_seconds_total|process_resident_memory_bytes|go_goroutines"
NODE_HEALTH_DROP_BEGIN = "      # BEGIN Fugue unhealthy node proxy drop\n"
NODE_HEALTH_DROP_END = "      # END Fugue unhealthy node proxy drop\n"
NODE_HEALTH_DROP_RULES = (
    "      - source_labels: [__meta_kubernetes_node_condition_ready]\n"
    "        regex: \"true\"\n"
    "        action: keep\n"
    "      - source_labels: [__meta_kubernetes_node_label_fugue_io_node_health]\n"
    "        regex: \"blocked\"\n"
    "        action: drop\n"
    "      - source_labels: [__meta_kubernetes_node_annotationpresent_fugue_io_edge_release_hold]\n"
    "        regex: \"true\"\n"
    "        action: drop\n"
)


def compare_recent_proxy_series(proxy, legacy, direct):
    # PromQL matching does not include __name__ by default. Copy the
    # metric name to an ordinary label before ignoring only transport labels.
    # last_over_time bounds evidence to real samples in the comparison window;
    # a stale instant series or the evaluation timestamp cannot pass it.
    def recent(selector):
        return ('label_replace(last_over_time({__name__=~".+",' + selector + '}[135s]), '
                '"fugue_verify_metric", "$1", "__name__", "(.+)")')

    old, new = recent(legacy), recent(direct)
    expression = f"(count({old} and ignoring(job,transport) {new}) == count({old})) > 0"
    evidence = query_prometheus(proxy, expression)
    # A successful check returns the number of matched series (never their
    # labels), and an empty legacy set must not count as equivalent coverage.
    return len(evidence) == 1


def cadvisor_direct_nodes(policy):
    entries = policy.get("cadvisorDirectNodes", [])
    if not isinstance(entries, list) or len(entries) > 32:
        raise ValueError("invalid cAdvisor direct node list")
    nodes = {}
    for entry in entries:
        if not isinstance(entry, dict) or set(entry) != {"name", "uid"}:
            raise ValueError("cAdvisor cutover requires a node name and UID")
        name, uid = entry["name"], entry["uid"]
        if (not isinstance(name, str) or len(name) > 253 or
                not re.fullmatch(r"[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?", name) or name in nodes or
                not isinstance(uid, str) or not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", uid)):
            raise ValueError("invalid or duplicate cAdvisor node identity")
        nodes[name] = uid
    return nodes


def previous_cadvisor_selection(config):
    """Decode only the canonical block emitted by this publisher."""
    starts, ends = config.count(CADVISOR_DROP_BEGIN), config.count(CADVISOR_DROP_END)
    if not starts and not ends:
        return set()
    if starts != 1 or ends != 1 or config.index(CADVISOR_DROP_BEGIN) >= config.index(CADVISOR_DROP_END):
        raise ValueError("ambiguous managed cAdvisor cutover block")
    block = config.split(CADVISOR_DROP_BEGIN, 1)[1].split(CADVISOR_DROP_END, 1)[0]
    match = re.fullmatch(
        r"      - source_labels: \[__meta_kubernetes_node_name\]\n"
        r"        regex: (\"[^\n]+\")\n        action: drop\n", block)
    if not match:
        raise ValueError("existing cAdvisor cutover is not canonical")
    names = [name.replace("[.]", ".") for name in json.loads(match[1]).split("|")]
    if (names != sorted(set(names)) or any(
            not re.fullmatch(r"[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?", name) for name in names)
            or json.loads(match[1]) != "|".join(name.replace(".", "[.]") for name in names)):
        raise ValueError("existing cAdvisor selection cannot be verified")
    return set(names)


def cadvisor_proxy_selection(config, nodes):
    starts = config.count(CADVISOR_DROP_BEGIN)
    ends = config.count(CADVISOR_DROP_END)
    if starts != ends or starts > 1 or (starts and config.index(CADVISOR_DROP_BEGIN) > config.index(CADVISOR_DROP_END)):
        raise ValueError("ambiguous managed cAdvisor cutover block")
    if not nodes and not starts:
        return config
    matches = list(re.finditer(r"(?m)^  - job_name: fugue-kubernetes-cadvisor[ \t]*$", config))
    if len(matches) != 1:
        raise ValueError("expected exactly one chart-owned cAdvisor proxy job")
    match = matches[0]
    following = re.search(r"(?m)^(?:  - job_name:|[a-z_]+:)", config[match.end():])
    end = match.end() + following.start() if following else len(config)
    job = config[match.start():end]
    if starts:
        if CADVISOR_DROP_BEGIN not in job or CADVISOR_DROP_END not in job:
            raise ValueError("managed cAdvisor cutover block is outside its job")
        job = job[:job.index(CADVISOR_DROP_BEGIN)] + job[job.index(CADVISOR_DROP_END) + len(CADVISOR_DROP_END):]
    if nodes:
        header = "    relabel_configs:\n"
        if job.count(header) != 1 or not re.search(r"(?m)^        replacement: /api/v1/nodes/\$1/proxy/metrics/cadvisor$", job):
            raise ValueError("cAdvisor predecessor is not the expected node proxy")
        regex = "|".join(name.replace(".", "[.]") for name in sorted(nodes))
        gate = (CADVISOR_DROP_BEGIN + f"      - source_labels: [{CADVISOR_DROP_LABEL}]\n"
                f"        regex: {json.dumps(regex)}\n        action: drop\n" + CADVISOR_DROP_END)
        job = job.replace(header, header + gate, 1)
    return config[:match.start()] + job + config[end:]



def _validated_node_identities(entries, label):
    if not isinstance(entries, list) or len(entries) > 32:
        raise ValueError(f"invalid {label} direct node list")
    nodes = {}
    for entry in entries:
        if not isinstance(entry, dict) or set(entry) != {"name", "uid"}:
            raise ValueError(f"{label} cutover requires a node name and UID")
        name, uid = entry["name"], entry["uid"]
        if (not isinstance(name, str) or len(name) > 253 or
                not re.fullmatch(r"[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?", name) or name in nodes or
                not isinstance(uid, str) or not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", uid)):
            raise ValueError(f"invalid or duplicate {label} node identity")
        nodes[name] = uid
    return nodes


def kubelet_direct_nodes(policy):
    drop_nodes = _validated_node_identities(policy.get("kubeletDirectNodes", []), "kubelet")
    dedup_nodes = _validated_node_identities(policy.get("kubeletDirectDedupNodes", []), "kubelet dedup")
    if drop_nodes.keys() & dedup_nodes.keys():
        raise ValueError("kubeletDirectNodes and kubeletDirectDedupNodes must be disjoint")
    return drop_nodes, dedup_nodes


def previous_kubelet_selection(config):
    starts, ends = config.count(KUBELET_DROP_BEGIN), config.count(KUBELET_DROP_END)
    if not starts and not ends:
        return set()
    if starts != 1 or ends != 1 or config.index(KUBELET_DROP_BEGIN) >= config.index(KUBELET_DROP_END):
        raise ValueError("ambiguous managed kubelet cutover block")
    block = config.split(KUBELET_DROP_BEGIN, 1)[1].split(KUBELET_DROP_END, 1)[0]
    match = re.fullmatch(
        r"      - source_labels: \[__meta_kubernetes_node_name\]\n"
        r"        regex: (\"[^\n]+\")\n        action: drop\n", block)
    if not match:
        raise ValueError("existing kubelet cutover is not canonical")
    names = [name.replace("[.]", ".") for name in json.loads(match[1]).split("|")]
    if (names != sorted(set(names)) or any(
            not re.fullmatch(r"[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?", name) for name in names)
            or json.loads(match[1]) != "|".join(name.replace(".", "[.]") for name in names)):
        raise ValueError("existing kubelet selection cannot be verified")
    return set(names)


def previous_kubelet_dedup_selection(config):
    starts, ends = config.count(KUBELET_DEDUP_BEGIN), config.count(KUBELET_DEDUP_END)
    if not starts and not ends:
        return set()
    if starts != 1 or ends != 1 or config.index(KUBELET_DEDUP_BEGIN) >= config.index(KUBELET_DEDUP_END):
        raise ValueError("ambiguous managed kubelet dedup block")
    block = config.split(KUBELET_DEDUP_BEGIN, 1)[1].split(KUBELET_DEDUP_END, 1)[0]
    match = re.fullmatch(
        r"(?:    metric_relabel_configs:\n)?"
        r"      - source_labels: \[node, __name__\]\n"
        r"        regex: (\"[^\n]+\")\n        action: drop\n", block)
    if not match:
        raise ValueError("existing kubelet dedup is not canonical")
    raw_regex = json.loads(match[1])
    suffix = f";(?:{KUBELET_ALLOWLIST_REGEX})"
    if not raw_regex.startswith("(?:") or not raw_regex.endswith(")" + suffix):
        raise ValueError("existing kubelet dedup selection cannot be verified")
    inner = raw_regex[3:-len(")" + suffix)]
    names = [name.replace("[.]", ".") for name in inner.split("|")]
    if (names != sorted(set(names)) or any(
            not re.fullmatch(r"[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?", name) for name in names)
            or inner != "|".join(name.replace(".", "[.]") for name in names)):
        raise ValueError("existing kubelet dedup selection cannot be verified")
    return set(names)


def kubelet_proxy_selection(config, drop_nodes, dedup_nodes):
    if drop_nodes.keys() & dedup_nodes.keys():
        raise ValueError("kubeletDirectNodes and kubeletDirectDedupNodes must be disjoint")
    drop_starts, drop_ends = config.count(KUBELET_DROP_BEGIN), config.count(KUBELET_DROP_END)
    if drop_starts != drop_ends or drop_starts > 1 or (drop_starts and config.index(KUBELET_DROP_BEGIN) > config.index(KUBELET_DROP_END)):
        raise ValueError("ambiguous managed kubelet cutover block")
    dedup_starts, dedup_ends = config.count(KUBELET_DEDUP_BEGIN), config.count(KUBELET_DEDUP_END)
    if dedup_starts != dedup_ends or dedup_starts > 1 or (dedup_starts and config.index(KUBELET_DEDUP_BEGIN) > config.index(KUBELET_DEDUP_END)):
        raise ValueError("ambiguous managed kubelet dedup block")
    if not drop_nodes and not dedup_nodes and not drop_starts and not dedup_starts:
        return config
    matches = list(re.finditer(r"(?m)^  - job_name: fugue-kubernetes-nodes[ \t]*$", config))
    if len(matches) != 1:
        raise ValueError("expected exactly one chart-owned kubelet proxy job")
    match = matches[0]
    following = re.search(r"(?m)^(?:  - job_name:|[a-z_]+:)", config[match.end():])
    end = match.end() + following.start() if following else len(config)
    job = config[match.start():end]
    if drop_starts:
        if KUBELET_DROP_BEGIN not in job or KUBELET_DROP_END not in job:
            raise ValueError("managed kubelet cutover block is outside its job")
        job = job[:job.index(KUBELET_DROP_BEGIN)] + job[job.index(KUBELET_DROP_END) + len(KUBELET_DROP_END):]
    if dedup_starts:
        if KUBELET_DEDUP_BEGIN not in job or KUBELET_DEDUP_END not in job:
            raise ValueError("managed kubelet dedup block is outside its job")
        job = job[:job.index(KUBELET_DEDUP_BEGIN)] + job[job.index(KUBELET_DEDUP_END) + len(KUBELET_DEDUP_END):]
    if drop_nodes or dedup_nodes:
        header = "    relabel_configs:\n"
        if job.count(header) != 1 or not re.search(r"(?m)^        replacement: /api/v1/nodes/\$1/proxy/metrics$", job):
            raise ValueError("kubelet predecessor is not the expected node proxy")
    if drop_nodes:
        regex = "|".join(name.replace(".", "[.]") for name in sorted(drop_nodes))
        gate = (KUBELET_DROP_BEGIN + f"      - source_labels: [{CADVISOR_DROP_LABEL}]\n"
                f"        regex: {json.dumps(regex)}\n        action: drop\n" + KUBELET_DROP_END)
        job = job.replace("    relabel_configs:\n", "    relabel_configs:\n" + gate, 1)
    if dedup_nodes:
        inner = "|".join(name.replace(".", "[.]") for name in sorted(dedup_nodes))
        regex = f"(?:{inner});(?:{KUBELET_ALLOWLIST_REGEX})"
        metric_header = "    metric_relabel_configs:\n"
        rule = (f"      - source_labels: [node, __name__]\n"
                f"        regex: {json.dumps(regex)}\n        action: drop\n")
        if metric_header in job:
            if job.count(metric_header) != 1:
                raise ValueError("expected at most one metric_relabel_configs in kubelet proxy job")
            job = job.replace(metric_header, metric_header + KUBELET_DEDUP_BEGIN + rule + KUBELET_DEDUP_END, 1)
        else:
            if not job.endswith("\n"):
                job += "\n"
            job += KUBELET_DEDUP_BEGIN + metric_header + rule + KUBELET_DEDUP_END
    return config[:match.start()] + job + config[end:]


def drop_unready_or_blocked_nodes(policy):
    enabled = policy.get("dropUnreadyOrBlockedNodes", False)
    if type(enabled) is not bool:
        raise ValueError("dropUnreadyOrBlockedNodes must be boolean")
    return enabled


def node_proxy_health_selection(config, enabled):
    for job_name, proxy_suffix in (
        (KUBELET_PROXY_JOB, "/proxy/metrics"),
        (CADVISOR_PROXY_JOB, "/proxy/metrics/cadvisor"),
    ):
        matches = list(re.finditer(rf"(?m)^  - job_name: {re.escape(job_name)}[ 	]*$", config))
        if not matches:
            if enabled:
                raise ValueError(f"expected exactly one chart-owned {job_name} job")
            continue
        if len(matches) != 1:
            raise ValueError(f"expected exactly one chart-owned {job_name} job")
        match = matches[0]
        following = re.search(r"(?m)^(?:  - job_name:|[a-z_]+:)", config[match.end():])
        end = match.end() + following.start() if following else len(config)
        job = config[match.start():end]
        starts, ends = job.count(NODE_HEALTH_DROP_BEGIN), job.count(NODE_HEALTH_DROP_END)
        if starts != ends or starts > 1 or (starts and job.index(NODE_HEALTH_DROP_BEGIN) > job.index(NODE_HEALTH_DROP_END)):
            raise ValueError(f"ambiguous managed unhealthy node drop block in {job_name}")
        if starts:
            job = job[:job.index(NODE_HEALTH_DROP_BEGIN)] + job[job.index(NODE_HEALTH_DROP_END) + len(NODE_HEALTH_DROP_END):]
        if enabled:
            header = "    relabel_configs:\n"
            if job.count(header) != 1 or not re.search(rf"(?m)^        replacement: /api/v1/nodes/\$1{re.escape(proxy_suffix)}$", job):
                raise ValueError(f"{job_name} predecessor is not the expected node proxy")
            gate = NODE_HEALTH_DROP_BEGIN + NODE_HEALTH_DROP_RULES + NODE_HEALTH_DROP_END
            job = job.replace(header, header + gate, 1)
        config = config[:match.start()] + job + config[end:]
    return config


def traffic_rules(policy):
    return static_rules(policy, 'trafficPublicationAlerts', TRAFFIC_RULE_FILE, TRAFFIC_RULE_OWNER)


def backup_rules(policy):
    return static_rules(policy, 'backupFreshnessAlerts', BACKUP_RULE_FILE, BACKUP_RULE_OWNER)


def static_rules(policy, setting, filename, owner):
    enabled = policy.get(setting, False)
    if type(enabled) is not bool:
        raise ValueError(f'invalid {setting} alert configuration')
    if not enabled:
        return None
    body = (Path(__file__).resolve().parents[1] / 'deploy/helm/fugue/files' / filename).read_text()
    if not body.startswith(owner):
        raise ValueError(f'{filename} ownership marker missing')
    return body


def lifecycle_rules(policy):
    setting = policy.get('storageLifecycleAlerts', {'version': 1, 'enabled': False})
    if (not isinstance(setting, dict) or set(setting) != {'version', 'enabled'} or
            type(setting['version']) is not int or setting['version'] != 1 or type(setting['enabled']) is not bool):
        raise ValueError('invalid storage lifecycle alert configuration')
    if not setting['enabled']:
        return None
    rules = []
    for name, expression, duration in [
        ('FugueStorageLifecyclePolicyInvalid', 'fugue_storage_lifecycle_policy_read_failed == 1', '5m'),
        ('FugueStorageLifecycleAuditFailed', '(fugue_storage_lifecycle_last_run_failed == 1) and (fugue_storage_lifecycle_audit_enabled == 1)', '10m'),
        ('FugueStorageLifecycleAuditStale', '(time() - fugue_storage_lifecycle_last_success_timestamp_seconds > 2 * fugue_storage_lifecycle_interval_seconds) and (fugue_storage_lifecycle_audit_enabled == 1)', '10m'),
    ]:
        rules.append({'alert': name, 'expr': expression, 'for': duration,
                      'labels': {'severity': 'warning'}, 'annotations': {'summary': name, 'description': 'Storage observation/cleanup needs investigation; this alert does not authorize deleting protected history.'}})
    if any(job.get("job_name") == "fugue-observation-heartbeat-retention" for job in policy.get("additionalScrapeConfigs", [])):
        owner = 'fugue_observation_heartbeat_retention_writer_owner{owner="worker"} == 1'
        heartbeat = 'fugue_observation_heartbeat_retention_'
        recovery = f'(time() - {heartbeat}completed_timestamp_seconds) > on(pod,pod_uid) (2 * {heartbeat}interval_seconds + 60)'
        never_completed = f'({owner}) unless on(pod,pod_uid) {heartbeat}completed_timestamp_seconds'
        for name, expression, duration in [
            ('FugueSignedHeartbeatRetentionUnavailable',
             f'(up{{job="fugue-observation-heartbeat-retention"}} == 0) or ({heartbeat}storage_available == 0) or '
             f'(({heartbeat}policy_valid == 0 or {heartbeat}credential_valid == 0) and on(pod,pod_uid) ({owner}))', '5m'),
            ('FugueSignedHeartbeatRetentionStalled',
             f'(({recovery}) or ({never_completed})) and on(pod,pod_uid) ({owner}) and on(pod,pod_uid) ({heartbeat}enabled == 1)', '5m'),
            ('FugueSignedHeartbeatRetentionIntegrityFailure',
             f'(increase({heartbeat}integrity_failures[10m]) > 0) and on(pod,pod_uid) ({owner})', '0m'),
        ]:
            rules.append({'alert': name, 'expr': expression, 'for': duration, 'labels': {'severity': 'warning'},
                          'annotations': {'summary': name, 'description': 'Check the dedicated heartbeat worker and the signed audit boundary.'}})
    # Capacity monitoring intentionally covers EVERY measured PVC in a namespace
    # opting into lifecycle audit, including but not falsely limited to PostgreSQL.
    free = '(100 * max by(namespace,persistentvolumeclaim) (kubelet_volume_stats_available_bytes) / max by(namespace,persistentvolumeclaim) (kubelet_volume_stats_capacity_bytes))'
    for level, severity in [('warning', 'warning'), ('pressure', 'warning'), ('critical', 'page')]:
        threshold = f'max by(namespace) (fugue_storage_lifecycle_free_percent_threshold{{level="{level}"}})'
        expression = free + ' < on(namespace) group_left ' + threshold
        # A removed/invalid/disabled policy must not keep old thresholds active.
        expression += ' and on(namespace) (max by(namespace) (fugue_storage_lifecycle_audit_enabled) == 1)'
        rules.append({'alert': 'FugueStorageVolumeFree' + level.title(), 'expr': expression, 'for': '10m',
                      'labels': {'severity': severity}, 'annotations': {'summary': 'Low available space on a measured Fugue namespace PVC', 'description': 'Investigate PVC space and WAL/maintenance headroom. Unknown and protected history must not be deleted to satisfy a threshold.'}})
    return LIFECYCLE_RULE_OWNER + json.dumps({'groups': [{'name': 'fugue-storage-lifecycle', 'rules': rules}]}, sort_keys=True) + '\n'


def lifecycle_rule_path(config, policy):
    return managed_rule_path(config, LIFECYCLE_RULE_PATH, lifecycle_rules(policy))


def managed_rule_path(config, path, rules):
    if config.count(path) > 1:
        raise ValueError('duplicate managed rule path')
    config = config.replace(path, '')
    if rules is None:
        return config
    headers = list(re.finditer(r'(?m)^rule_files:[ \t]*\n', config))
    if len(headers) != 1:
        raise ValueError('expected one block-style rule_files section')
    at = headers[0].end()
    return config[:at] + path + config[at:]


def additional_scrapes(config, policy):
    """Own only a marked block; preserve every unrelated job and root setting.

    JSON field values are YAML flow values. promtool validates the complete
    configuration using the running Prometheus version before any mutation.
    An empty list removes the managed block, allowing configuration rollback.
    """
    jobs = policy.get("additionalScrapeConfigs", [])
    if not isinstance(jobs, list):
        raise ValueError("additionalScrapeConfigs must be a list")
    if config.count(MANAGED_BEGIN) != config.count(MANAGED_END) or config.count(MANAGED_BEGIN) > 1:
        raise ValueError("ambiguous managed scrape block")
    if MANAGED_BEGIN in config:
        start, end = config.index(MANAGED_BEGIN), config.index(MANAGED_END)
        if end < start:
            raise ValueError("invalid managed scrape block")
        config = config[:start] + config[end + len(MANAGED_END):]
    names = set()
    blocks = []
    for job in jobs:
        name = job.get("job_name", "") if isinstance(job, dict) else ""
        if not isinstance(name, str) or not re.fullmatch(r"[a-zA-Z0-9_-]+", name) or name in names:
            raise ValueError("invalid or duplicate additional scrape job name")
        names.add(name)
        # A job outside the owned block belongs to Helm or another policy.
        if re.search(r"(?m)^\s*-\s*job_name:\s*[\"']?" + re.escape(name) + r"[\"']?\s*$", config):
            raise ValueError("additional scrape job conflicts with existing job: " + name)
        block = "  - job_name: " + name + "\n"
        for key, value in job.items():
            if not re.fullmatch(r"[a-z_]+", key):
                raise ValueError("invalid scrape config field")
            if key != "job_name":
                block += "    " + key + ": " + json.dumps(value, allow_nan=False) + "\n"
        blocks.append(block)
    if not blocks:
        return config
    headers = list(re.finditer(r"(?m)^scrape_configs:[ \t]*\n", config))
    if len(headers) != 1:
        raise ValueError("expected one block-style scrape_configs section")
    start = headers[0].end()
    next_root = re.search(r"(?m)^[a-zA-Z_][a-zA-Z0-9_]*:", config[start:])
    end = start + next_root.start() if next_root else len(config)
    return config[:end].rstrip("\n") + "\n" + MANAGED_BEGIN + "".join(blocks) + MANAGED_END + config[end:]


def scrape_job_present(config, name):
    return bool(re.search(r"(?m)^ *- job_name: *[\"']?" + re.escape(name) + r"[\"']?[ \t]*$", config))


def run(args, data=None):
    return subprocess.run(args, input=data, text=True, capture_output=True, check=True, timeout=40).stdout


def project(config, policy):
    if policy.get("version") != 1 or not policy.get("componentPorts"):
        raise ValueError("unsupported or empty scrape policy")
    entries = policy["componentPorts"]
    if len(entries) != len(set(entries)):
        raise ValueError("duplicate component/port policy")
    for entry in entries:
        component, port = entry.split(";")
        if port not in {"metrics", "health", "http"} or ".*" in component:
            raise ValueError("unbounded component or unsupported port")
        re.compile(component)
    match = list(re.finditer(r"(?m)^([ ]*)- job_name: *" + re.escape(policy["job"]) + r"\s*$", config))
    if len(match) != 1:
        raise ValueError("expected exactly one configured scrape job")
    start = match[0].start()
    indent = match[0].group(1)
    next_job = re.search(r"(?m)^" + re.escape(indent) + r"- job_name:", config[match[0].end():])
    end = match[0].end() + next_job.start() if next_job else len(config)
    block = config[start:end]
    # Only replace existing keep/drop gates over component and port labels;
    # retain instance, namespace, pod labels and every other scrape job.
    rule = re.compile(r"(?m)^([ ]*)- source_labels: \[(__meta_kubernetes_pod_label_app_kubernetes_io_component(?:, __meta_kubernetes_pod_container_port_name)?|__meta_kubernetes_pod_container_port_name)\]\n\1  regex: [^\n]+\n\1  action: (?:keep|drop)\n")
    gates = list(rule.finditer(block))
    if not gates:
        raise ValueError("expected explicit component/port relabel gates")
    prefix = gates[0].group(1)
    replacement = (prefix + "- source_labels: [__meta_kubernetes_pod_label_app_kubernetes_io_component, __meta_kubernetes_pod_container_port_name]\n" + prefix + "  regex: " + json.dumps("|".join(entries)) + "\n" + prefix + "  action: keep\n")
    first = True
    def replace(_):
        nonlocal first
        if first:
            first = False
            return replacement
        return ""
    block = rule.sub(replace, block)
    new = lifecycle_rule_path(additional_scrapes(config[:start] + block + config[end:], policy), policy)
    new = managed_rule_path(new, TRAFFIC_RULE_PATH, traffic_rules(policy))
    new = managed_rule_path(new, BACKUP_RULE_PATH, backup_rules(policy))
    new = cadvisor_proxy_selection(new, cadvisor_direct_nodes(policy))
    drop_nodes, dedup_nodes = kubelet_direct_nodes(policy)
    new = kubelet_proxy_selection(new, drop_nodes, dedup_nodes)
    return node_proxy_health_selection(new, drop_unready_or_blocked_nodes(policy))


def query_prometheus(proxy, expression):
    response = json.loads(run(["kubectl", "get", "--raw", proxy + "/api/v1/query?" + urlencode({"query": expression})]))
    if response.get("status") != "success":
        raise RuntimeError("Prometheus verification query failed")
    return response.get("data", {}).get("result", [])


def read_loaded_config(proxy):
    response = json.loads(run(["kubectl", "get", "--raw", proxy + "/api/v1/status/config"]))
    yaml = response.get("data", {}).get("yaml")
    if response.get("status") != "success" or not isinstance(yaml, str) or not yaml:
        raise RuntimeError("Prometheus loaded configuration is unavailable")
    return yaml


def prometheus_pod_proxy(namespace, name):
    return f"/api/v1/namespaces/{namespace}/pods/{name}:9090/proxy"


def verify_etcd_direct_cutover(proxy, base, policy, old_config):
    """Fail closed before changing the ConfigMap; never accept a count alone."""
    cutover = policy.get("etcdDirectCutover", False)
    if type(cutover) is not bool:
        raise ValueError("etcdDirectCutover must be boolean")
    has_legacy = scrape_job_present(old_config, ETCD_LEGACY_JOB)
    retains_legacy = any(job.get("job_name") == ETCD_LEGACY_JOB for job in policy.get("additionalScrapeConfigs", []))
    if not cutover:
        if has_legacy and not retains_legacy:
            raise ValueError("retiring the etcd proxy requires an explicit direct cutover")
        return
    if retains_legacy:
        raise ValueError("cannot retire etcd proxy while declaring the legacy job")
    nodes = json.loads(run(base + ["get", "nodes", "-l", "node-role.kubernetes.io/etcd=true", "-o", "json"]))["items"]
    expected = {item["metadata"]["name"] for item in nodes}
    if not expected:
        raise RuntimeError("etcd cutover requires a nonempty member inventory")

    def fresh_nodes(job, metric):
        transport = ',transport="direct_mtls"' if job == ETCD_DIRECT_JOB else ""
        selector = f'{metric}{{job="{job}"{transport}}}'
        records = query_prometheus(proxy, f'({selector} == 1) and ((time()-timestamp({selector})) < 90)' if metric == "up"
                                   else f'(time()-timestamp({selector})) < 90')
        return {record["metric"].get("node") for record in records}

    for metric in ("up", "etcd_disk_wal_fsync_duration_seconds_count",
                   "etcd_disk_backend_commit_duration_seconds_count", "etcd_mvcc_db_total_size_in_bytes",
                   "etcd_server_has_leader"):
        if fresh_nodes(ETCD_DIRECT_JOB, metric) != expected:
            raise RuntimeError("etcd direct targets do not cover the current member inventory: " + metric)
    if not has_legacy:
        return
    if fresh_nodes(ETCD_LEGACY_JOB, "up") != expected:
        raise RuntimeError("etcd proxy baseline is incomplete; do not retire it")

    def fresh_series(job):
        transport = ',transport="direct_mtls"' if job == ETCD_DIRECT_JOB else ""
        records = query_prometheus(proxy,
            '(time()-timestamp(label_replace({__name__=~"etcd_.+",job="' + job + '"' + transport +
            '}, "fugue_verify_metric", "$1", "__name__", "(.+)")))<90')
        series = {}
        for record in records:
            labels = record["metric"]
            if not labels.get("fugue_verify_metric") or labels.get("node") not in expected:
                raise RuntimeError("etcd sample is missing its series or member identity")
            series.setdefault(labels["node"], set()).add(tuple(sorted(
                (k, v) for k, v in labels.items() if k not in {"job", "transport"})))
        return series

    legacy, direct = fresh_series(ETCD_LEGACY_JOB), fresh_series(ETCD_DIRECT_JOB)
    if set(legacy) != expected or set(direct) != expected or any(not legacy[n] <= direct[n] for n in expected):
        raise RuntimeError("etcd direct scrape does not cover every fresh legacy series; keep the proxy")


def cadvisor_active_proxy_nodes(proxy):
    targets = json.loads(run(["kubectl", "get", "--raw", proxy + "/api/v1/targets?state=active"]))
    entries = targets.get("data", {}).get("activeTargets")
    if targets.get("status") != "success" or not isinstance(entries, list) or not entries:
        raise RuntimeError("cAdvisor active proxy targets are unavailable")
    return {target.get("labels", {}).get("node") for target in entries if target.get("scrapePool") == CADVISOR_PROXY_JOB}


def verify_cadvisor_direct_cutover(proxy, base, nodes, *, loaded=False, require_comparator=()):
    if not nodes:
        return set()
    inventory = json.loads(run(base + ["get", "node", *sorted(nodes), "-o", "json"]))
    items = inventory["items"] if inventory.get("kind") == "List" else [inventory]
    found = {item["metadata"]["name"]: item["metadata"]["uid"] for item in items
             if any(condition.get("type") == "Ready" and condition.get("status") == "True"
                    for condition in item.get("status", {}).get("conditions", []))}
    if found != nodes:
        raise RuntimeError("cAdvisor direct node incarnation is absent or not Ready")
    # Only count actual scrape targets. Historical remote-write series do not
    # prove that the old proxy has been removed, or restored after a rollback.
    proxy_targets = cadvisor_active_proxy_nodes(proxy)
    if loaded and proxy_targets & nodes.keys():
        raise RuntimeError("a selected cAdvisor node still has an active proxy target")
    required = set(require_comparator)
    if not required <= nodes.keys() or not required <= proxy_targets:
        raise RuntimeError("cAdvisor proxy comparator is missing before a new node cutover")
    for node in sorted(nodes):
        direct = f'job="{CADVISOR_DIRECT_JOB}",node="{node}",transport="direct_mtls"'
        legacy = f'job="{CADVISOR_PROXY_JOB}",node="{node}"'
        for metric in ("up", "container_memory_working_set_bytes"):
            series = f"{metric}{{{direct}}}"
            expr = f"(time()-timestamp({series}))<135"
            if metric == "up":
                expr = f"({series}==1) and ({expr})"
            evidence = query_prometheus(proxy, expr)
            if not evidence or (metric == "up" and len(evidence) != 1):
                raise RuntimeError(f"fresh direct cAdvisor {metric} missing for {node}")
        if loaded or node not in proxy_targets:
            continue
        baseline = f"up{{{legacy}}}"
        if len(query_prometheus(proxy, f"({baseline}==1) and ((time()-timestamp({baseline}))<135)")) != 1:
            raise RuntimeError(f"healthy cAdvisor proxy baseline missing for {node}")
        if node in required:
            # The direct interval is 60s. A last successful scrape must not
            # hide intermittent errors or a just-started receiver.
            direct_window = f"up{{{direct}}}[10m]"
            steady = (f"(min_over_time({direct_window})==1) and "
                      f"(count_over_time({direct_window})>=9)")
            if len(query_prometheus(proxy, steady)) != 1:
                raise RuntimeError(f"cAdvisor direct scrape has not passed a 10-minute health window for {node}")

        if not compare_recent_proxy_series(proxy, legacy, direct):
            raise RuntimeError(f"cAdvisor direct scrape does not cover every fresh proxy series for {node}")
    return proxy_targets & nodes.keys()

def kubelet_active_proxy_nodes(proxy):
    targets = json.loads(run(["kubectl", "get", "--raw", proxy + "/api/v1/targets?state=active"]))
    entries = targets.get("data", {}).get("activeTargets")
    if targets.get("status") != "success" or not isinstance(entries, list) or not entries:
        raise RuntimeError("kubelet active proxy targets are unavailable")
    return {target.get("labels", {}).get("node") for target in entries if target.get("scrapePool") == KUBELET_PROXY_JOB}


def verify_kubelet_direct_cutover(proxy, base, drop_nodes, dedup_nodes, *, loaded=False, require_comparator=(), already_deduped=()):
    all_nodes = {**drop_nodes, **dedup_nodes}
    if not all_nodes:
        return set()
    inventory = json.loads(run(base + ["get", "node", *sorted(all_nodes), "-o", "json"]))
    items = inventory["items"] if inventory.get("kind") == "List" else [inventory]
    found = {item["metadata"]["name"]: item["metadata"]["uid"] for item in items
             if any(condition.get("type") == "Ready" and condition.get("status") == "True"
                    for condition in item.get("status", {}).get("conditions", []))}
    if found != all_nodes:
        raise RuntimeError("kubelet direct node incarnation is absent or not Ready")
    proxy_targets = kubelet_active_proxy_nodes(proxy)
    if loaded:
        if proxy_targets & drop_nodes.keys():
            raise RuntimeError("a dropped kubelet node still has an active proxy target")
        if not dedup_nodes.keys() <= proxy_targets:
            raise RuntimeError("a deduped kubelet node lost its active proxy target")
    required = set(require_comparator)
    deduped_before = set(already_deduped)
    if not required <= all_nodes.keys() or not required <= proxy_targets:
        raise RuntimeError("kubelet proxy comparator is missing before a new node cutover")
    for node in sorted(all_nodes):
        direct = f'job="{KUBELET_DIRECT_JOB}",node="{node}",transport="direct_mtls"'
        legacy = f'job="{KUBELET_PROXY_JOB}",node="{node}",__name__=~"{KUBELET_ALLOWLIST_REGEX}"'
        for metric in ("up", "kubelet_running_pods"):
            series = f"{metric}{{{direct}}}"
            expr = f"(time()-timestamp({series}))<135"
            if metric == "up":
                expr = f"({series}==1) and ({expr})"
            evidence = query_prometheus(proxy, expr)
            if not evidence or (metric == "up" and len(evidence) != 1):
                raise RuntimeError(f"fresh direct kubelet {metric} missing for {node}")
        if loaded or node not in proxy_targets:
            continue
        baseline = f'up{{job="{KUBELET_PROXY_JOB}",node="{node}"}}'
        if len(query_prometheus(proxy, f"({baseline}==1) and ((time()-timestamp({baseline}))<135)")) != 1:
            raise RuntimeError(f"healthy kubelet proxy baseline missing for {node}")
        if node in required:
            direct_window = f"up{{{direct}}}[10m]"
            steady = (f"(min_over_time({direct_window})==1) and "
                      f"(count_over_time({direct_window})>=9)")
            if len(query_prometheus(proxy, steady)) != 1:
                raise RuntimeError(f"kubelet direct scrape has not passed a 10-minute health window for {node}")
        if node in deduped_before and node not in required:
            continue
        if not compare_recent_proxy_series(proxy, legacy, direct):
            raise RuntimeError(f"kubelet direct scrape does not cover every fresh allowlisted proxy series for {node}")
    return proxy_targets & all_nodes.keys()


def verify_queries(proxy, queries):
    # Each configured predicate returns a nonempty vector on success. A stale
    # metric or an absent target must not be accepted as a successful rollout.
    deadline = time.monotonic() + 120
    pending = list(queries)
    while pending:
        pending = [expression for expression in queries if not query_prometheus(proxy, expression)]
        if not pending:
            return
        if time.monotonic() >= deadline:
            raise RuntimeError("Prometheus metric verification failed: " + "; ".join(pending))
        time.sleep(5)


def restore_failed_cutover(base, policy, predecessor, applied_data, pods, previous_cadvisor_targets, previous_kubelet_targets=None):
    """Restore only our own write, not another publisher's configuration."""
    if previous_kubelet_targets is None:
        previous_kubelet_targets = {}
    cm = json.loads(run(base + ["get", "configmap", policy["configMap"], "-o", "json"]))
    if cm["metadata"]["uid"] != predecessor["metadata"]["uid"] or cm["data"] != applied_data:
        raise RuntimeError("cAdvisor cutover rollback refused: live ConfigMap no longer matches this write")
    patch = [
        {"op": "test", "path": "/metadata/resourceVersion", "value": cm["metadata"]["resourceVersion"]},
        {"op": "replace", "path": "/data", "value": predecessor["data"]},
    ]
    run(base + ["patch", "configmap", policy["configMap"], "--type=json", "--patch-file=/dev/stdin"], json.dumps(patch))
    for pod in pods:
        name = pod["metadata"]["name"]
        wait_for_prometheus_projection(base, policy, name, predecessor["data"]["prometheus.yml"])
        reload_prometheus(base, policy, name)
        proxy = prometheus_pod_proxy(policy["namespace"], name)
        deadline = time.monotonic() + 20
        while (not previous_cadvisor_targets.get(name, set()) <= cadvisor_active_proxy_nodes(proxy) or
               (previous_kubelet_targets.get(name) and not previous_kubelet_targets[name] <= kubelet_active_proxy_nodes(proxy))):
            if time.monotonic() >= deadline:
                raise RuntimeError("rollback config was reloaded but the previous proxy targets are absent")
            time.sleep(2)
    print("Restored the exact previous Prometheus ConfigMap and reloaded the affected Prometheus processes")


def restore_failed_cadvisor_cutover(base, policy, predecessor, applied_data, pods, previous_targets):
    restore_failed_cutover(base, policy, predecessor, applied_data, pods, previous_targets)


def wait_for_prometheus_projection(base, policy, name, expected, *, deadline=None):
    if deadline is None:
        deadline = time.monotonic() + 180
    while run(base + ["exec", name, "-c", policy["container"], "--", "cat", policy["configPath"]]) != expected:
        if time.monotonic() >= deadline:
            raise RuntimeError("projected Prometheus config has not converged")
        time.sleep(5)


def reload_prometheus(base, policy, name):
    proxy = prometheus_pod_proxy(policy["namespace"], name)
    before = query_prometheus(proxy, "prometheus_config_last_reload_success_timestamp_seconds")
    if not before:
        raise RuntimeError("Prometheus config reload timestamp is unavailable")
    previous_reload = max(float(sample["value"][1]) for sample in before)
    run(base + ["exec", name, "-c", policy["container"], "--", "/bin/sh", "-c", "kill -HUP 1"])
    verify_queries(proxy, ["prometheus_config_last_reload_successful == 1",
                           "prometheus_config_last_reload_success_timestamp_seconds > " + str(previous_reload)])


def public_dns_targets_match(services, endpoints, targets, check):
    """Compare selected backends, not merely a count of healthy DNS Pods."""
    selected = {service["metadata"]["name"] for service in services
                if re.fullmatch(check["serviceNamePattern"], service["metadata"]["name"])}
    if not selected:
        return False
    expected = set()
    for endpoint in endpoints:
        service = endpoint["metadata"]["name"]
        if service not in selected:
            continue
        for subset in endpoint.get("subsets", []):
            for address in subset.get("addresses", []) + subset.get("notReadyAddresses", []):
                ref = address.get("targetRef", {})
                if ref.get("kind") == "Pod" and ref.get("name"):
                    expected.add((service, ref["name"]))
    if {service for service, _ in expected} != selected:
        return False
    observed = {(target.get("labels", {}).get("service"), target.get("labels", {}).get("pod"))
                for target in targets if target.get("labels", {}).get("job") == check["job"] and target.get("health") == "up"}
    return expected == observed


def verify_public_dns_targets(base, proxy, check):
    deadline = time.monotonic() + 120
    while True:
        services = json.loads(run(base + ["get", "services", "-l", check["serviceLabelSelector"], "-o", "json"]))["items"]
        endpoints = json.loads(run(base + ["get", "endpoints", "-o", "json"]))["items"]
        targets = json.loads(run(["kubectl", "get", "--raw", proxy + "/api/v1/targets?state=active"]))["data"]["activeTargets"]
        if public_dns_targets_match(services, endpoints, targets, check):
            return
        if time.monotonic() >= deadline:
            raise RuntimeError("public DNS metrics targets do not match the selected Service backends")
        time.sleep(5)


def without_managed_rules(config, *, loaded=False):
    # The projected config uses two spaces, Prometheus normalizes lists to column zero.
    paths = {p.lstrip() if loaded else p for p in (LIFECYCLE_RULE_PATH, TRAFFIC_RULE_PATH, BACKUP_RULE_PATH)}
    seen = set()
    result = []
    in_rules = False
    for line in config.splitlines(keepends=True):
        if line.strip() and not line.startswith((" ", "-", "#")):
            in_rules = line.rstrip() == "rule_files:"
        if line in paths:
            if not in_rules or line in seen:
                raise ValueError("misplaced or duplicate managed rule path")
            seen.add(line)
            continue
        result.append(line)
    return "".join(result)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("policy")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--check-cadvisor", action="store_true", help="Only inspect the live cAdvisor comparison")
    args = parser.parse_args()
    policy = json.loads(Path(args.policy).read_text())
    base = ["kubectl", "-n", policy["namespace"]]
    cadvisor_nodes = cadvisor_direct_nodes(policy)
    kubelet_drop_nodes, kubelet_dedup_nodes = kubelet_direct_nodes(policy)
    if args.check_cadvisor:
        if args.apply or not cadvisor_nodes:
            raise ValueError("--check-cadvisor needs a nonempty cohort and cannot be applied")
        proxy = (f"/api/v1/namespaces/{policy['namespace']}/services/http:"
                 f"{policy['deployment']}:http/proxy")
        verify_cadvisor_direct_cutover(proxy, base, cadvisor_nodes)
        print("The declared cAdvisor nodes have fresh direct samples and match the active proxy comparator")
        return
    cm = json.loads(run(base + ["get", "configmap", policy["configMap"], "-o", "json"]))
    old = cm["data"]["prometheus.yml"]
    new = project(old, policy)
    if policy.get("etcdDirectCutover", False) and scrape_job_present(new, ETCD_LEGACY_JOB):
        raise ValueError("legacy etcd job is owned outside the managed block")
    rules = lifecycle_rules(policy)
    files = {LIFECYCLE_RULE_FILE: (rules, LIFECYCLE_RULE_OWNER),
             BACKUP_RULE_FILE: (backup_rules(policy), BACKUP_RULE_OWNER),
             TRAFFIC_RULE_FILE: (traffic_rules(policy), TRAFFIC_RULE_OWNER)}
    for filename, (_, owner) in files.items():
        if filename in cm['data'] and not cm['data'][filename].startswith(owner):
            raise ValueError(f'{filename} is owned by another publisher')
    changed = old != new or any(cm['data'].get(name) != body for name, (body, _) in files.items())
    deployment = json.loads(run(base + ["get", "deployment", policy["deployment"], "-o", "json"]))
    selector = ",".join(k + "=" + v for k, v in deployment["spec"]["selector"]["matchLabels"].items())
    pods = json.loads(run(base + ["get", "pods", "-l", selector, "-o", "json"]))["items"]
    pods = [p for p in pods if any(c.get("type") == "Ready" and c.get("status") == "True" for c in p["status"].get("conditions", []))]
    if not pods:
        raise RuntimeError("no Ready Prometheus process to validate and reload")
    newly_selected = cadvisor_nodes.keys() - previous_cadvisor_selection(old)
    previous_kubelet_dedup = previous_kubelet_dedup_selection(old)
    newly_kubelet = (kubelet_drop_nodes.keys() | kubelet_dedup_nodes.keys()) - (previous_kubelet_selection(old) | previous_kubelet_dedup)
    rules_only = changed and without_managed_rules(old) == without_managed_rules(new)
    rollback_needed = rules_only or bool(newly_selected or newly_kubelet)
    loaded_before = {}
    previous_targets = {}
    previous_kubelet_targets = {}
    for pod in pods:
        name = pod["metadata"]["name"]
        proxy = prometheus_pod_proxy(policy["namespace"], name)
        if rules_only:
            wait_for_prometheus_projection(base, policy, name, old)
            loaded_before[name] = read_loaded_config(proxy)
        else:
            check_config = read_loaded_config(proxy) if policy.get("etcdDirectCutover") is True else old
            verify_etcd_direct_cutover(proxy, base, policy, check_config)
            previous_targets[name] = verify_cadvisor_direct_cutover(
                proxy, base, cadvisor_nodes, require_comparator=newly_selected)
            previous_kubelet_targets[name] = verify_kubelet_direct_cutover(
                proxy, base, kubelet_drop_nodes, kubelet_dedup_nodes, require_comparator=newly_kubelet, already_deduped=previous_kubelet_dedup)
        for body, _ in files.values():
            if body is not None:
                run(base + ["exec", "-i", pod["metadata"]["name"], "-c", policy["container"], "--", "/bin/promtool", "check", "rules", "/dev/stdin"], body)
        run(base + ["exec", "-i", pod["metadata"]["name"], "-c", policy["container"], "--", "/bin/promtool", "check", "config", "/dev/stdin"], new)
    print(json.dumps({"changed": changed, "validatedPods": len(pods), "apply": args.apply}))
    if not args.apply:
        return
    applied_data = dict(cm["data"], **{"prometheus.yml": new})
    if changed:
        patch = [{"op": "test", "path": "/metadata/resourceVersion", "value": cm["metadata"]["resourceVersion"]}, {"op": "replace", "path": "/data/prometheus.yml", "value": new}]
        for filename, (body, _) in files.items():
            if body is not None:
                patch.append({'op': 'add', 'path': '/data/' + filename, 'value': body})
                applied_data[filename] = body
            elif filename in cm['data']:
                patch.append({'op': 'remove', 'path': '/data/' + filename})
                del applied_data[filename]
        run(base + ["patch", "configmap", policy["configMap"], "--type=json", "--patch-file=/dev/stdin"], json.dumps(patch))
    try:
        verify_applied_policy(base, policy, pods, new, files, rules, cadvisor_nodes, kubelet_drop_nodes, kubelet_dedup_nodes, loaded_before)
    except Exception:
        if changed and rollback_needed:
            restore_failed_cutover(base, policy, cm, applied_data, pods, previous_targets, previous_kubelet_targets)
        raise
    print("Prometheus scrape policy loaded without replacing Pods or TSDB")


def verify_applied_policy(base, policy, pods, new, files, rules, cadvisor_nodes, kubelet_drop_nodes=None, kubelet_dedup_nodes=None, loaded_before=None):
    for pod in pods:
        name = pod["metadata"]["name"]
        deadline = time.monotonic() + 180
        wait_for_prometheus_projection(base, policy, name, new, deadline=deadline)
        for filename, (body, _) in files.items():
            if body is None:
                continue
            rule_path = str(Path(policy['configPath']).parent / filename)
            while run(base + ['exec', name, '-c', policy['container'], '--', 'cat', rule_path]) != body:
                if time.monotonic() >= deadline:
                    raise RuntimeError(f'projected rules have not converged: {filename}')
                time.sleep(5)
            run(base + ['exec', name, '-c', policy['container'], '--', '/bin/promtool', 'check', 'rules', rule_path])
        run(base + ["exec", name, "-c", policy["container"], "--", "/bin/promtool", "check", "config", policy["configPath"]])
        reload_prometheus(base, policy, name)
    # Inspect the live loaded configuration, not just the mounted file.
    for pod in pods:
        proxy = prometheus_pod_proxy(policy["namespace"], pod["metadata"]["name"])
        deadline = time.monotonic() + 30
        while True:
            yaml = read_loaded_config(proxy)
            extra_loaded = all(scrape_job_present(yaml, job["job_name"]) for job in policy.get("additionalScrapeConfigs", []))
            retired = not policy.get("etcdDirectCutover", False) or not scrape_job_present(yaml, ETCD_LEGACY_JOB)
            if "|".join(policy["componentPorts"]) in yaml and extra_loaded and retired:
                break
            if time.monotonic() >= deadline:
                raise RuntimeError("Prometheus did not load the new scrape policy")
            time.sleep(2)
        if loaded_before:
            before = loaded_before[pod["metadata"]["name"]]
            if without_managed_rules(yaml, loaded=True) != without_managed_rules(before, loaded=True):
                raise RuntimeError("Prometheus scrape configuration changed during a rules-only reload")
        else:
            if policy.get("etcdDirectCutover") is True:
                # Check member identity again after loading. Count-only PromQL
                # predicates cannot detect an inventory change during projection.
                verify_etcd_direct_cutover(proxy, base, policy, yaml)
            if cadvisor_nodes:
                deadline = time.monotonic() + 20
                while cadvisor_active_proxy_nodes(proxy) & cadvisor_nodes.keys():
                    if time.monotonic() >= deadline:
                        raise RuntimeError("selected cAdvisor proxy targets have not converged")
                    time.sleep(2)
            verify_cadvisor_direct_cutover(proxy, base, cadvisor_nodes, loaded=True)
            if kubelet_drop_nodes:
                deadline = time.monotonic() + 20
                while kubelet_active_proxy_nodes(proxy) & kubelet_drop_nodes.keys():
                    if time.monotonic() >= deadline:
                        raise RuntimeError("selected kubelet proxy targets have not converged")
                    time.sleep(2)
            if kubelet_drop_nodes or kubelet_dedup_nodes:
                verify_kubelet_direct_cutover(proxy, base, kubelet_drop_nodes or {}, kubelet_dedup_nodes or {}, loaded=True)
            verify_queries(proxy, policy.get("verificationQueries", []))
        if any(body is not None for body, _ in files.values()):
            loaded_rules = json.loads(run(['kubectl', 'get', '--raw', proxy + '/api/v1/rules']))
            groups = loaded_rules.get('data', {}).get('groups', [])
            expected_alerts = {rule['alert'] for rule in json.loads(rules.removeprefix(LIFECYCLE_RULE_OWNER))['groups'][0]['rules']} if rules else set()
            if rules is not None and not any(group.get('name') == 'fugue-storage-lifecycle'
                    and {rule.get('name') for rule in group.get('rules', [])} == expected_alerts for group in groups):
                raise RuntimeError('Prometheus did not load lifecycle alert rules')
            if files[TRAFFIC_RULE_FILE][0] is not None and not any(
                    g.get('name') == 'fugue-traffic-publication' and
                    [r.get('name') for r in g.get('rules', [])] == ['FugueTrafficPublicationTimedOut'] for g in groups):
                raise RuntimeError('Prometheus did not load traffic publication alert')
            if files[BACKUP_RULE_FILE][0] is not None and not any(
                    g.get('name') == 'fugue-backup-freshness' and
                    {r.get('name') for r in g.get('rules', [])} == {'FugueBackupScheduleBlocked', 'FugueBackupSuccessOverdue'}
                    for g in groups):
                raise RuntimeError('Prometheus did not load backup freshness alerts')
        if not loaded_before and policy.get("publicDNSTargets"):
            verify_public_dns_targets(base, proxy, policy["publicDNSTargets"])


if __name__ == "__main__":
    main()
