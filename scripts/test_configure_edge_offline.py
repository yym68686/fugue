import copy
from threading import Barrier
import unittest
from unittest.mock import patch

from scripts import configure_edge_offline as offline
from scripts.test_reconfigure_physical_dns import Ledger, fixture as physical_fixture


def preview_digest(hold):
    return offline.preview_recovery([hold])[0]['declaration_digest']


class OfflineConfigurationTests(unittest.TestCase):
    def test_passive_worker_result_binding(self):
        target = {key: 'test-' + key for key in offline.WORKER_TARGET_FIELDS}
        code = dict(target)
        code['worker_release_digest'] = code.pop('release_digest')
        policy = {'worker_target': target, 'passive_since': '2026-01-01T00:00:00Z'}
        observation = {'last_result': 'passive_forward_verified', 'route_code': code}
        self.assertTrue(offline.worker_target_observed(policy, observation))
        self.assertFalse(offline.worker_target_observed({'worker_target': target}, observation))
        self.assertFalse(offline.worker_target_observed(policy, dict(observation, last_result='route_code_verified')))
        code['worker_release_digest'] = 'other'
        self.assertFalse(offline.worker_target_observed(policy, observation))

    def test_passive_recovery_uses_no_probe_parameters(self):
        config, _ = self.fixture()
        policy = config['projection_policy']
        hold = policy['offline_edges'][0]
        hold['recovery'] = {'passive_since': '2026-01-01T00:00:00Z',
                            'success_threshold': 2, 'failure_threshold': 1}
        self.assertEqual(offline.holds(policy)[0], hold)
        declaration = dict(edge_id='edge-a', edge_group_id='edge-group-a', public_ipv4='8.8.8.8',
                           reason='quota_exhausted', recovery=hold['recovery'])
        self.assertEqual(preview_digest(declaration),
                         'sha256:d0f39425e91255fd25bf4deda99483fefb74c105e8c2d88d3da97cc4b9936762')
        for key, value in [('capacity', {}), ('hostname', 'app.example.test'),
                           ('probe_interval_seconds', 300), ('success_threshold', True)]:
            changed = copy.deepcopy(policy)
            changed['offline_edges'][0]['recovery'][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                offline.holds(changed)

    def test_publication_uses_bounded_complete_preview_client(self):
        import json
        from pathlib import Path
        from tempfile import TemporaryDirectory

        config, _ = self.fixture()
        with TemporaryDirectory() as directory:
            declaration = Path(directory) / "config.json"
            declaration.write_text(json.dumps(config))
            evidence = Path(directory) / "evidence.json"
            with patch("sys.argv", ["configure_edge_offline", str(declaration), "--evidence", str(evidence)]), \
                 patch.dict("os.environ", {"FUGUE_API_KEY": "synthetic-fixture"}), \
                 patch.object(offline, "publish", return_value={}) as publish, patch("builtins.print"):
                offline.main()
        self.assertIsInstance(publish.call_args.args[1], offline.ConfigurationAPI)

    def test_preview_failure_evidence_is_bounded_and_contains_no_values(self):
        before = {'intent': {'routes': [{'credential': 'private-before'} for index in range(300)]}}
        after = {'intent': {'routes': [{'credential': 'private-after'} for index in range(300)]}}
        evidence = offline.preview_evidence(before, after)
        self.assertEqual(len(evidence['changed_paths']), 256)
        self.assertEqual(evidence['changed_paths_omitted'], 44)
        self.assertNotEqual(evidence['before_intent_digest'], evidence['after_intent_digest'])
        self.assertNotIn('private-', str(evidence))

    def test_runtime_summary_is_explicit_and_preserves_all_admission_fields(self):
        valid = {'preview_mode':'runtime_summary','runtime_summary':{'schema':'fugue.runtime-preview-summary/v1','full_snapshot_digest':'sha256:'+'a'*64,'omitted_physical_evidence_count':1,'omitted_physical_evidence_bytes':1024},'omitted_runtime_fields':['selected_edge_group','decision_id','exclusion_evidence','runtime_snapshot.dns_selections[].physical_evidence'],'runtime_snapshot':{'dns_selections':[{'hostname':'app.example.test','candidates':[{'edge_id':'edge-b'}]}],'facts':{'offline_edge_recovery':{'observations':[{'edge_id':'edge-a','admitted':False}]}},'dns_edge_endpoints':[{'edge_id':'edge-b'}]}}
        original = copy.deepcopy(valid)
        self.assertEqual(offline.validate_runtime_summary(valid),valid['runtime_summary'])
        self.assertEqual(valid, original)
        for scenario in ['old-runtime','missing-summary','null-summary','bad-digest','omitted-facts','missing-omission','negative-bytes','too-many','bool-count','remaining-raw','empty-size']:
            changed = copy.deepcopy(valid)
            if scenario == 'old-runtime': changed['preview_mode']='runtime'
            elif scenario == 'missing-summary': changed.pop('runtime_summary')
            elif scenario == 'null-summary': changed['runtime_summary']=None
            elif scenario == 'bad-digest': changed['runtime_summary']['full_snapshot_digest']='unverified'
            elif scenario == 'omitted-facts': changed['omitted_runtime_fields'].append('runtime_snapshot.facts')
            elif scenario == 'missing-omission': changed['omitted_runtime_fields']=[]
            elif scenario == 'negative-bytes': changed['runtime_summary']['omitted_physical_evidence_bytes']=-1
            elif scenario == 'too-many': changed['runtime_summary']['omitted_physical_evidence_count']=2
            elif scenario == 'bool-count': changed['runtime_summary']['omitted_physical_evidence_count']=True
            elif scenario == 'remaining-raw': changed['runtime_snapshot']['dns_selections'][0]['physical_evidence']={}
            elif scenario == 'empty-size': changed['runtime_summary']['omitted_physical_evidence_bytes']=0
            with self.subTest(scenario=scenario), self.assertRaises(ValueError):offline.validate_runtime_summary(changed)
        empty=copy.deepcopy(valid);empty['runtime_summary'].update(omitted_physical_evidence_count=0,omitted_physical_evidence_bytes=0)
        offline.validate_runtime_summary(empty)

    def fixture(self):
        config, _, source = physical_fixture()
        config.pop('hostname')
        config.update(schema='fugue.edge-offline-reconfiguration/v1', baseline_mode='latest_verified_same_policy')
        config['precondition']['operation'] = 'edge_offline'
        source['dns_placement_mode'] = 'consumer_readiness'
        config['projection_policy'] = copy.deepcopy(source)
        config['projection_policy']['generation'] += '-offline'
        config['projection_policy']['offline_edges'] = [{'edge_id': 'edge-a', 'edge_group_id': 'edge-group-a', 'public_ipv4': '8.8.8.8', 'reason': 'maintenance', 'expected_recovery_date': '2020-01-01'}]
        return config, source

    def test_recovery_pins_the_last_verified_source_even_while_removal_is_pending(self):
        config, _ = self.fixture()
        config['precondition']['operation'] = 'edge_maintenance_recovery'
        with self.assertRaisesRegex(ValueError, 'exact verified full'):
            offline.validate(config)
        config['baseline_mode'] = 'declared'
        offline.validate(config)
        old = dict(config['projection_policy'], generation='last-held')
        for case in ('exact', 'wrong owner', 'different policy', 'newer failed gray', 'different evidence',
                     'different full', 'mismatched source'):
            with self.subTest(case):
                declared = copy.deepcopy(config)
                api = Ledger(*physical_fixture())
                prior = api.artifacts['dns-source']
                prior.update(generation=old['generation'], content=old, content_hash=offline.digest(old))
                full = api.authorities[('release_set', 'global', 'full')]
                full['artifact']['metadata'].update(producer_policy_release_id='held-release',
                                                    producer_dns_policy_id=prior['id'],
                                                    producer_dns_policy_digest=prior['content_hash'])
                full['release']['released_at'] = '2025-01-01T00:00:00Z'
                if case == 'wrong owner':
                    full['artifact']['metadata']['producer_policy_release_id'] = 'old-release'
                elif case == 'different policy':
                    declared['projection_policy']['offline_edges'][0]['public_ipv4'] = '9.9.9.9'
                elif case == 'newer failed gray':
                    gray = copy.deepcopy(full)
                    gray['release'].update(released_at='2025-01-01T00:01:00Z', verification_state='failed')
                    api.authorities[('release_set', 'global', 'gray')] = gray
                elif case == 'different evidence':
                    api.lkg['verification_evidence_hash'] = 'sha256:' + '0' * 64
                elif case == 'different full':
                    full['release']['fencing_token'] += 1
                elif case == 'mismatched source':
                    prior['content_hash'] = 'sha256:' + '1' * 64
                if case == 'exact':
                    self.assertEqual(offline.publication_baseline(declared, api), config)
                else:
                    with self.assertRaises(ValueError):
                        offline.publication_baseline(declared, api)
                self.assertFalse(api.release_bodies)

    def test_explicit_hold_and_resume_preserve_other_policy(self):
        config, source = self.fixture()
        offline.validate(config)
        self.assertEqual(offline.check_delta(source, config['projection_policy']), 'edge-a')
        resumed = copy.deepcopy(source)
        resumed['generation'] += '-resumed'
        self.assertEqual(offline.check_delta(config['projection_policy'], resumed), 'edge-a')
        for change in ['quorum', 'deadline', 'two', 'date']:
            changed = copy.deepcopy(config['projection_policy'])
            if change == 'quorum':
                changed['minimum_healthy_edges'] = 10
            elif change == 'deadline':
                changed['max_stale_seconds'] = 900
            elif change == 'two':
                changed['offline_edges'].append({**changed['offline_edges'][0], 'edge_id': 'edge-b'})
            else:
                changed['offline_edges'][0]['expected_recovery_date'] = '2026-02-30'
            with self.assertRaises(ValueError):
                offline.check_delta(source, changed)

    def test_hosted_worker_permission_does_not_restart_or_end_dns_recovery(self):
        config, _ = self.fixture()
        hold = config['projection_policy']['offline_edges'][0]
        with self.assertRaises(ValueError):
            offline.validate(config | {'projection_policy': config['projection_policy'] | {'offline_edges': [hold | {'keep_hosted_route_tls': True}]}})
        hold.update(reason='quota_exhausted', recovery={'hostname': 'app.example.test', 'path': '/', 'probe_interval_seconds': 300, 'probe_timeout_seconds': 5, 'success_threshold': 3, 'failure_threshold': 1, 'freshness_seconds': 1800})
        previous = copy.deepcopy(config['projection_policy'])
        pin = preview_digest(hold)
        hold['keep_hosted_route_tls'] = True
        config['projection_policy']['generation'] += '-hosted'
        offline.validate(config)
        self.assertEqual(offline.check_delta(previous, config['projection_policy']), hold['edge_id'])
        self.assertEqual(preview_digest(hold), pin)
        hold['keep_hosted_route_tls'] = 'true'
        with self.assertRaises(ValueError):
            offline.validate(config)

    def test_independent_worker_grant_keeps_same_dns_recovery_identity(self):
        config, _ = self.fixture()
        hold = config['projection_policy']['offline_edges'][0]
        hold.update(reason='quota_exhausted', recovery={'hostname': 'api.example.test', 'path': '/', 'probe_interval_seconds': 300, 'probe_timeout_seconds': 5, 'success_threshold': 3, 'failure_threshold': 1, 'freshness_seconds': 1800})
        hold.pop('expected_recovery_date')
        hold['worker_enrollment'] = dict(id='a'*32, node_uid='11111111-1111-1111-1111-111111111111', service_account='worker-account', daemonset_uids=['22222222-2222-2222-2222-222222222222'], pod_created_after='2030-01-01T00:00:00Z')
        previous = copy.deepcopy(config['projection_policy'])
        pin = preview_digest(hold)
        self.assertEqual(pin, 'sha256:29db956b07289dc7761a3421444a3b9df04a2af3156a944f6b6590f541958f02')
        grant = dict(name='local-worker', uid='33333333-3333-3333-3333-333333333333', edge_image='registry.example/system/edge@sha256:'+'a'*64, caddy_image='registry.example/system/caddy@sha256:'+'b'*64)
        hold['worker_enrollment']['independent_deployment'] = grant
        config['projection_policy']['generation'] += '-handoff'
        offline.validate(config)
        self.assertEqual(offline.check_delta(previous, config['projection_policy']), hold['edge_id'])
        self.assertEqual(preview_digest(hold), pin)
        for invalid in (dict(grant, uid=hold['worker_enrollment']['node_uid']), dict(grant, edge_image='registry.example/system/edge:latest'), dict(grant, unknown=True)):
            hold['worker_enrollment']['independent_deployment'] = invalid
            with self.assertRaises(ValueError):
                offline.validate(config)

    def test_worker_target_requires_an_exact_release_and_changes_recovery_digest(self):
        config, _ = self.fixture()
        hold = config['projection_policy']['offline_edges'][0]
        hold.pop('expected_recovery_date')
        hold.update(reason='quota_exhausted', recovery={'hostname': 'api.example.test', 'path': '/', 'probe_interval_seconds': 300, 'probe_timeout_seconds': 5, 'success_threshold': 3, 'failure_threshold': 1, 'freshness_seconds': 1800})
        old = preview_digest(hold)
        target = dict(node_uid='11111111-1111-1111-1111-111111111111', service_uid='22222222-2222-2222-2222-222222222222', release_digest='sha256:'+'c'*64, worker_source_sha='d'*40, worker_image_digest='sha256:'+'e'*64)
        hold['recovery']['worker_target'] = target
        offline.validate(config)
        self.assertNotEqual(preview_digest(hold), old)
        self.assertEqual(preview_digest(hold), 'sha256:db2945a0fd087a6d0c841ac29a710dac9d840f721ccc59fe0a96b82b4ccb3453')
        for invalid in (dict(target, service_uid=target['node_uid']), dict(target, release_digest='latest'), dict(target, fake='yes')):
            hold['recovery']['worker_target'] = invalid
            with self.assertRaises(ValueError):
                offline.validate(config)
        hold['recovery']['worker_target'] = target
        code = dict(target)
        code['worker_release_digest'] = code.pop('release_digest')
        self.assertTrue(offline.worker_target_observed(hold['recovery'], {'last_result': 'route_code_verified', 'route_code': code}))
        self.assertFalse(offline.worker_target_observed(hold['recovery'], {'last_result': 'route_code_verified', 'route_code': dict(code, worker_release_digest=None)}))
        self.assertTrue(offline.worker_target_observed(dict(hold['recovery'], capacity={}), {'capacity': {'code': code}}))

    def test_preview_rejects_held_candidate_and_unrelated_changes(self):
        config, _ = self.fixture()
        before = {'business_snapshot_revision': 'before', 'intent': {'dns': [{'hostname': 'app.example.test'}]}, 'policy': {'minimum_healthy_edges': 1}, 'issues': []}
        after = copy.deepcopy(before)
        after['runtime_snapshot'] = {'dns_edge_endpoints': [{'edge_id': 'edge-b'}]}
        self.assertEqual(offline.validate_preview(before, after, config['projection_policy']), ['edge-b'])
        for field in ['candidate', 'intent', 'policy', 'issue']:
            changed = copy.deepcopy(after)
            if field == 'candidate':
                changed['runtime_snapshot']['dns_edge_endpoints'][0]['edge_id'] = 'edge-a'
            elif field == 'issue':
                changed['issues'] = [{'code': 'new_failure'}]
            else:
                changed[field] = {}
            with self.assertRaises(ValueError):
                offline.validate_preview(before, changed, config['projection_policy'])

    def test_complete_previews_start_together_and_are_read_only(self):
        started = Barrier(2, timeout=2)

        def api(method, path):
            self.assertEqual(method, 'GET')
            self.assertTrue(path.endswith('&view=runtime_summary'))
            started.wait()
            return path.split('=', 1)[1].split('&', 1)[0]

        self.assertEqual(offline.capture_preview_pair(api, 'previous', 'successor'), ('previous', 'successor'))

    def test_concurrent_business_deploy_replaces_the_whole_pair_but_never_exempts_route_fields(self):
        config, _ = self.fixture()
        before = {'preview_mode': 'runtime_summary', 'business_snapshot_revision': 'r1',
                  'intent': {'routes': [{'deployment_generation': 'd1', 'cache_namespace': 'n1'}]},
                  'policy': {'scope': 'global'}, 'issues': [],
                  'omitted_runtime_fields': ['runtime_snapshot.dns_selections[].physical_evidence'],
                  'runtime_summary': {'schema': 'fugue.runtime-preview-summary/v1', 'full_snapshot_digest': 'sha256:'+'a'*64, 'omitted_physical_evidence_count': 0, 'omitted_physical_evidence_bytes': 0},
                  'runtime_snapshot': {'dns_edge_endpoints': [{'edge_id': 'edge-b'}]}}
        advanced = copy.deepcopy(before)
        advanced['business_snapshot_revision'] = 'r2'
        advanced['intent']['routes'][0].update(deployment_generation='d2', cache_namespace='n2')
        captured = []
        fake_api = object()
        with patch.object(offline, 'capture_preview_pair', side_effect=[(before, advanced), (advanced, advanced)]) as read:
            result = offline.preview_candidates(config, fake_api, lambda x: captured.append(copy.deepcopy(x)), {}, 'old', 'new')
            self.assertEqual(result, ['edge-b'])
            self.assertEqual([call.args for call in read.call_args_list], [(fake_api, 'old', 'new')]*2)
        history = captured[-1]['preview_attempts']
        self.assertEqual(len(history), 2)
        self.assertIn('/intent/routes/0/deployment_generation', history[0]['changed_paths'])
        self.assertEqual(history[1]['changed_paths'], [])

        for scenario, mode, pairs, error, calls in [
            ('keeps drifting', 'latest_verified_same_policy', [(before, advanced)]*2, offline.OfflinePreviewIntentChanged, 2),
            ('manual baseline', 'declared', [(before, advanced)], offline.OfflinePreviewIntentChanged, 1),
            ('same revision', 'latest_verified_same_policy', [(before, advanced | {'business_snapshot_revision': 'r1'})], ValueError, 1),
            ('unrelated policy delta', 'latest_verified_same_policy', [(before, before | {'policy': {'scope': 'global', 'minimum_healthy_edges': 2}})], ValueError, 1),
        ]:
            with self.subTest(scenario=scenario), patch.object(offline, 'capture_preview_pair', side_effect=pairs) as read:
                with self.assertRaises(error):
                    offline.preview_candidates(config | {'baseline_mode': mode}, fake_api, lambda _: None, {}, 'old', 'new')
                self.assertEqual(read.call_count, calls)
