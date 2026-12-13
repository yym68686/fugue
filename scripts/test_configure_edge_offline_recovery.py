import copy
import datetime
import unittest
from scripts import configure_edge_offline as offline
from scripts import test_configure_edge_offline as fixtures

def preview_digest(hold):
    return offline.preview_recovery([hold])[0]['declaration_digest']


class OfflineRecoveryConfigurationTests(unittest.TestCase):
    def test_provider_report_preserves_pinned_checkpoint(self):
        config, _ = fixtures.OfflineConfigurationTests().fixture()
        policy = config['projection_policy']
        hold = policy['offline_edges'][0]
        reset = dict(mode='provider_reported', provider_public_key='ab' * 32)
        hold.update(reason='quota_exhausted', recovery=dict(passive_since='2030-01-01T00:00:00Z',
                    success_threshold=1, failure_threshold=1, quota_reset=reset))
        before = copy.deepcopy(policy)
        instant = datetime.datetime.fromisoformat('2030-01-02T00:00:00+00:00')
        self.assertFalse(offline.preview_recovery([hold], captured_at=instant.isoformat())[0]['trial_authorized'])
        policy['generation'] = 'next'
        reset.update(reset_at='2030-01-02T00:00:00Z', provider_signature='ab' * 64)
        # Correct length is not proof of a provider signature.
        with self.assertRaisesRegex(ValueError, 'invalid provider quota reset signature'):
            offline.check_delta(before, policy)
        for change in [dict(provider_public_key='cd' * 32), dict(reset_at='2029-12-31T00:00:00Z'),
                       dict(provider_signature='invalid'), dict(mode='manual')]:
            changed = copy.deepcopy(policy)
            changed['offline_edges'][0]['recovery']['quota_reset'].update(change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                offline.check_delta(before, changed)

    def test_calendar_reset_uses_latest_exhaustion(self):
        config, _ = fixtures.OfflineConfigurationTests().fixture()
        hold = config['projection_policy']['offline_edges'][0]
        reset = dict(mode='scheduled_reset', monthly_day=31, time_zone='Asia/Shanghai')
        policy = dict(passive_since='2028-02-01T00:00:00Z', quota_reset=reset, success_threshold=1, failure_threshold=1)
        hold.update(reason='quota_exhausted', recovery=policy)
        offline.validate(config)
        boundary = datetime.datetime.fromisoformat('2028-02-28T16:00:00+00:00')
        self.assertFalse(offline.preview_recovery([hold], captured_at=(boundary - datetime.timedelta(seconds=1)).isoformat())[0]['trial_authorized'])
        self.assertTrue(offline.preview_recovery([hold], captured_at=boundary.isoformat())[0]['trial_authorized'])
        policy['passive_since'] = '2028-02-28T16:00:00Z'
        self.assertFalse(offline.preview_recovery([hold], captured_at=boundary.isoformat())[0]['trial_authorized'])
        self.assertEqual(datetime.datetime.fromisoformat(offline.preview_recovery([hold])[0]['monthly_boundary'].replace('Z', '+00:00')), datetime.datetime.fromisoformat('2028-03-30T16:00:00+00:00'))
        for change in [dict(time_zone='Local'), dict(monthly_day=32), dict(monthly_day=True), dict(reset_at='2028-03-01T00:00:00Z')]:
            policy['quota_reset'] = dict(reset, **change)
            with self.assertRaises(ValueError):
                offline.validate(config)

    def test_trial_uses_signed_capture_and_explicit_reset_without_success(self):
        config, _ = fixtures.OfflineConfigurationTests().fixture()
        policy = config['projection_policy']
        hold = policy['offline_edges'][0]
        start = '2030-01-01T00:00:00Z'
        reset = '2030-02-01T00:00:00Z'
        hold.update(reason='quota_exhausted', recovery=dict(passive_since=start, success_threshold=1, failure_threshold=1,
                                                            quota_reset=dict(mode='scheduled_reset', reset_at=reset)))
        code = dict(node_uid='node', front_pod_uid='front', worker_pod_uid='worker', service_uid='service',
                    authority_uid='authority', slot='a', fence=1, bundle='routes', worker_source_sha='a'*40)
        for field in ('worker_image_digest', 'authority_record_digest', 'front_image_digest', 'proxy_image_digest'):
            code[field] = 'sha256:'+'a'*64
        observation = dict(edge_id=hold['edge_id'], declaration_digest=preview_digest(hold),
                           trial=True, admitted=False, route_code=code, passive_identity_since=start, last_attempt=start)
        before = dict(business_snapshot_revision='before', intent=dict(dns=[dict(hostname='app.example.test')]), policy=dict(minimum_healthy_edges=1), issues=[])
        fact = dict(captured_at=reset, observations=[observation])
        after = dict(before, runtime_snapshot=dict(dns_edge_endpoints=[dict(edge_id=hold['edge_id'])], facts=dict(offline_edge_recovery=fact)))
        self.assertEqual(offline.validate_preview(before, after, policy), [hold['edge_id']])
        for change in (dict(route_code={}), dict(admitted=True), dict(passive_failure=start), dict(declaration_digest='wrong')):
            fact['observations'] = [dict(observation, **change)]
            with self.assertRaises(ValueError):
                offline.validate_preview(before, after, policy)
        fact.update(captured_at='2030-01-31T23:59:59Z', observations=[observation])
        with self.assertRaises(ValueError):
            offline.validate_preview(before, after, policy)

    def test_single_round_policy_and_preview_survive_collector_gap(self):
        config, _ = fixtures.OfflineConfigurationTests().fixture()
        hold = config['projection_policy']['offline_edges'][0]
        capacity = {'version':'edge-capacity-recovery-single-v3','traffic_class':'streaming','reference_edge_ids':['edge-b'],'minimum_bytes_per_second':262144,'max_elapsed_milliseconds':5000,'minimum_stable_seconds':0}
        hold['recovery'] = {'hostname':'api.example.test','path':'/','probe_interval_seconds':300,'probe_timeout_seconds':5,'success_threshold':1,'failure_threshold':1,'freshness_seconds':1800,'capacity':capacity}
        offline.validate(config)
        for key, value in [('success_threshold',3),('failure_threshold',2)]:
            changed = copy.deepcopy(config)
            changed['projection_policy']['offline_edges'][0]['recovery'][key] = value
            with self.assertRaises(ValueError): offline.validate(changed)
        for changes in [{'minimum_stable_seconds':600}, {'retain_admission_seconds':86400}, {'version':'edge-capacity-recovery-v1'}]:
            with self.assertRaises(ValueError):
                offline.validate_capacity_policy(dict(capacity, **changes), hold['edge_id'], 1800)
        success = datetime.datetime.fromisoformat('2030-01-01T00:00:00+00:00')
        code = {k:k for k in ['node_uid','front_pod_uid','worker_pod_uid','service_uid','authority_uid']}
        code.update({k:'sha256:'+'a'*64 for k in ['authority_record_digest','worker_image_digest','front_image_digest','proxy_image_digest']})
        code.update(worker_source_sha='b'*40,slot='a',fence=1,bundle='bundle-a')
        evidence = {'checked_at':success.isoformat(),'report_digest':'sha256:'+'c'*64,'route_digest':'sha256:'+'d'*64,'reference_edge_id':'edge-b','bytes':1<<20,'elapsed_milliseconds':2000,'bytes_per_second':524288,'code':code}
        observation = {'edge_id':hold['edge_id'],'declaration_digest':preview_digest(hold),'first_success':success.isoformat(),'last_success':success.isoformat(),'last_attempt':'2031-01-01T00:00:00Z','proof_valid_until':'2030-01-01T00:01:00Z','last_result':'reference_unavailable','successes':1,'failures':0,'admitted':True,'capacity':evidence}
        before = {'business_snapshot_revision':'before','intent':{'dns':[{'hostname':'app.example.test'}]},'policy':{'minimum_healthy_edges':1},'issues':[]}
        after = copy.deepcopy(before)
        after['runtime_snapshot'] = {'dns_edge_endpoints':[{'edge_id':hold['edge_id']},{'edge_id':'edge-b'}],'facts':{'offline_edge_recovery':{'captured_at':'2031-01-01T00:00:01Z','observations':[observation]}}}
        self.assertEqual(offline.validate_preview(before, after, config['projection_policy']), [hold['edge_id'],'edge-b'])
        for key, value in [('last_result','capacity_unavailable'),('successes',0),('failures',1),('admitted',False),('first_success','2029-12-31T23:00:00Z')]:
            changed = copy.deepcopy(after)
            changed['runtime_snapshot']['facts']['offline_edge_recovery']['observations'][0][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                offline.validate_preview(before, changed, config['projection_policy'])

    def test_continuity_capacity_policy_requires_explicit_bound(self):
        policy = {'version':'edge-capacity-recovery-continuity-v2','traffic_class':'streaming','reference_edge_ids':['edge-b'],'minimum_bytes_per_second':262144,'max_elapsed_milliseconds':5000,'minimum_stable_seconds':600,'retain_admission_seconds':86400}
        offline.validate_capacity_policy(policy, 'edge-a', 1800)
        for value in [None, True, 1799, 86401]:
            changed = dict(policy, retain_admission_seconds=value)
            with self.subTest(value=value), self.assertRaises(ValueError):
                offline.validate_capacity_policy(changed, 'edge-a', 1800)
        with self.assertRaises(ValueError):
            offline.validate_capacity_policy(dict(policy, version='edge-capacity-recovery-v1'), 'edge-a', 1800)

    def test_recovered_preview_binds_runtime_typed_declaration_digest(self):
        config, _ = fixtures.OfflineConfigurationTests().fixture()
        hold = config['projection_policy']['offline_edges'][0]
        hold.update(reason='quota_exhausted', expected_recovery_date='2030-01-01')
        hold['recovery'] = {'hostname':'api.example.test','path':'/a&b','probe_interval_seconds':300,'probe_timeout_seconds':5,'success_threshold':3,'failure_threshold':1,'freshness_seconds':1800}
        wire_digest = 'sha256:5f2a440655b056227813ab50cd3fe4ff772704af0fdc5b4f07c1c0e13ddb0dc0'
        self.assertEqual(preview_digest(hold), wire_digest)
        self.assertNotEqual(offline.digest(hold), wire_digest)
        before = {'business_snapshot_revision':'before','intent':{'dns':[{'hostname':'app.example.test'}]},'policy':{'minimum_healthy_edges':1},'issues':[]}
        after = copy.deepcopy(before)
        observation = {'edge_id':'edge-a','declaration_digest':wire_digest,'last_attempt':'2030-01-01T00:00:00Z','last_success':'2030-01-01T00:00:00Z','proof_valid_until':'2030-01-01T01:00:00Z','successes':3,'failures':0,'admitted':True}
        after['runtime_snapshot'] = {'dns_edge_endpoints':[{'edge_id':'edge-a'},{'edge_id':'edge-b'}],'facts':{'offline_edge_recovery':{'captured_at':'2030-01-01T00:00:01Z','observations':[observation]}}}
        self.assertEqual(offline.validate_preview(before, after, config['projection_policy']), ['edge-a','edge-b'])
        for key,value in [('declaration_digest',offline.digest(hold)),('proof_valid_until','2029-12-31T23:59:59Z'),('last_attempt','2030-01-01T00:10:00Z'),('admitted',False),('failures',1)]:
            changed = copy.deepcopy(after)
            changed['runtime_snapshot']['facts']['offline_edge_recovery']['observations'][0][key] = value
            with self.assertRaises(ValueError):
                offline.validate_preview(before, changed, config['projection_policy'])

    def test_recovery_policy_is_bounded_and_explicit(self):
        config, _ = fixtures.OfflineConfigurationTests().fixture()
        hold = config['projection_policy']['offline_edges'][0]
        hold['recovery'] = {'hostname':'api.example.test','path':'/','probe_interval_seconds':300,'probe_timeout_seconds':5,'success_threshold':3,'failure_threshold':1,'freshness_seconds':1800}
        offline.validate(config)
        for key,value in [('probe_interval_seconds',299),('success_threshold',1),('freshness_seconds',600)]:
            bad = copy.deepcopy(config); bad['projection_policy']['offline_edges'][0]['recovery'][key] = value
            with self.assertRaises(ValueError): offline.validate(bad)
        for path in ['//x','/x?bad=1','']:
            bad = copy.deepcopy(config); bad['projection_policy']['offline_edges'][0]['recovery']['path'] = path
            with self.assertRaises(ValueError): offline.validate(bad)

    def test_capacity_policy_and_preview_require_complete_code_and_transfer_evidence(self):
        config, _ = fixtures.OfflineConfigurationTests().fixture()
        hold = config['projection_policy']['offline_edges'][0]
        hold['recovery'] = {'hostname':'api.example.test','path':'/','probe_interval_seconds':300,'probe_timeout_seconds':5,'success_threshold':3,'failure_threshold':1,'freshness_seconds':1800}
        capacity = {'version':'edge-capacity-recovery-v1','traffic_class':'streaming','reference_edge_ids':['edge-b'],'minimum_bytes_per_second':262144,'max_elapsed_milliseconds':5000,'minimum_stable_seconds':600}
        hold['recovery']['capacity'] = capacity
        offline.validate(config)
        digest = preview_digest(hold)
        wire_hold=copy.deepcopy(hold);wire_hold['reason']='quota_exhausted';wire_hold.pop('expected_recovery_date',None)
        self.assertEqual(preview_digest(wire_hold),'sha256:cb5b318de682263959e35fd8548180d01ac29408af3777883036cc081b41ab03')
        legacy = copy.deepcopy(hold); legacy['recovery'].pop('capacity')
        self.assertNotEqual(digest, preview_digest(legacy))
        for key, value in [('reference_edge_ids',['edge-a']),('reference_edge_ids',['edge-b','edge-b']),('reference_edge_ids',['EDGE']),('minimum_stable_seconds',1801),('minimum_bytes_per_second',True),('max_elapsed_milliseconds',15001),('traffic_class','dynamic_api')]:
            changed = copy.deepcopy(config); changed['projection_policy']['offline_edges'][0]['recovery']['capacity'][key] = value
            with self.assertRaises(ValueError): offline.validate(changed)
        success = datetime.datetime.fromisoformat('2030-01-01T00:10:00+00:00')
        code = {k:k for k in ['node_uid','front_pod_uid','worker_pod_uid','service_uid','authority_uid']}
        code.update({k:'sha256:'+'a'*64 for k in ['authority_record_digest','worker_image_digest','front_image_digest','proxy_image_digest']})
        code.update(worker_source_sha='b'*40,slot='a',fence=1,bundle='bundle-a')
        e = {'checked_at':success.isoformat(),'report_digest':'sha256:'+'c'*64,'route_digest':'sha256:'+'d'*64,'reference_edge_id':'edge-b','bytes':1<<20,'elapsed_milliseconds':2000,'bytes_per_second':524288,'code':code}
        observation = {'first_success':'2030-01-01T00:00:00Z','last_result':'capacity_verified','successes':3,'failures':0,'capacity':e}
        observation.update(edge_id='edge-a', declaration_digest=digest, admitted=True, last_attempt=success.isoformat(),
                           last_success=success.isoformat(), proof_valid_until='2030-01-01T01:00:00Z')
        def ready(value):
            return offline.preview_recovery([hold], [value], success.isoformat())[0]['ready']
        self.assertTrue(ready(observation))
        for key,value in [('capacity',None),('last_result','code_not_current'),('first_success',success.isoformat()),('successes',0),('failures',1)]:
            changed=copy.deepcopy(observation);changed[key]=value
            self.assertFalse(ready(changed))
        for key,value in [('elapsed_milliseconds',6000),('bytes_per_second',1),('bytes',1),('reference_edge_id','edge-a'),('checked_at','2030-01-01T00:00:00Z'),('code',{})]:
            changed=copy.deepcopy(observation);changed['capacity'][key]=value
            self.assertFalse(ready(changed))
        with self.assertRaises(ValueError):
            ready(dict(observation, capacity=dict(e, bytes_per_second=float('nan'))))
        before={'business_snapshot_revision':'before','intent':{'dns':[{'hostname':'app.example.test'}]},'policy':{'minimum_healthy_edges':1},'issues':[]}
        after=copy.deepcopy(before)
        observation.update(edge_id='edge-a',declaration_digest=digest,admitted=True,last_attempt=success.isoformat(),last_success=success.isoformat(),proof_valid_until='2030-01-01T01:00:00Z')
        after['runtime_snapshot']={'dns_edge_endpoints':[{'edge_id':'edge-a'},{'edge_id':'edge-b'}],'facts':{'offline_edge_recovery':{'captured_at':success.isoformat(),'observations':[observation]}}}
        self.assertEqual(offline.validate_preview(before,after,config['projection_policy']),['edge-a','edge-b'])
        observation.pop('capacity')
        with self.assertRaises(ValueError):offline.validate_preview(before,after,config['projection_policy'])

if __name__ == '__main__': unittest.main()
