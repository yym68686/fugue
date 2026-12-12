import unittest
from unittest.mock import call, patch

from scripts import setup_capacity_namespace as network


class NamespaceOwnershipTest(unittest.TestCase):
    @patch.object(network, 'ip')
    def test_peer_removed_before_namespace(self, ip):
        network.remove_namespace()
        self.assertEqual(ip.call_args_list, [
            call('-n', network.NAMESPACE, 'link', 'delete', network.PEER_LINK),
            call('netns', 'delete', network.NAMESPACE),
        ])

    def test_avoid_existing_host_and_cluster_routes(self):
        routes = [{'dst': 'default'}, {'dst': '172.16.0.0/16'}, {'dst': '172.17.0.2'}]
        self.assertEqual(str(network.select_network(routes)), '172.17.1.0/30')
        with self.assertRaises(RuntimeError):
            network.select_network([{'dst': '172.16.0.0/12'}])

    @patch.object(network.subprocess, 'check_output', return_value=b'[]')
    @patch.object(network, 'ip')
    def test_default_route_is_scoped_to_observer(self, ip, routes):
        with patch.object(network, 'install_egress') as install:
            network.setup()
        install.assert_called_once()
        self.assertEqual(ip.call_args, call('-n', network.NAMESPACE, 'route', 'add',
                                           'default', 'via', '172.16.0.1', 'dev', network.PEER_LINK))

    def test_egress_requires_unique_default_and_rejects_dnat(self):
        routes = [{'dst': 'default', 'dev': 'eth0'}]
        rules = network.egress_rules(routes, '172.16.0.2')
        self.assertIn('iifname "fugue-cap0" ct status dnat drop', rules)
        self.assertIn('iifname "fugue-cap0" oifname "eth0" ip saddr 172.16.0.2 masquerade', rules)
        with self.assertRaises(RuntimeError):
            network.egress_rules(routes + [{'dst': 'default', 'dev': 'eth1'}], '172.16.0.2')

    @patch.object(network.subprocess, 'check_output', return_value=b'[]')
    @patch.object(network, 'ip', side_effect=[None, None, None, OSError, None])
    def test_link_failure_releases_namespace(self, ip, routes):
        with self.assertRaises(OSError):
            network.setup()
        self.assertEqual(ip.call_args, call('netns', 'delete', network.NAMESPACE))

    @patch.object(network, 'ip', side_effect=FileExistsError)
    def test_existing_namespace_is_preserved(self, ip):
        with self.assertRaises(FileExistsError):
            network.setup()
        ip.assert_called_once_with('netns', 'add', network.NAMESPACE)

    @patch.object(network, 'ip', side_effect=[None, OSError, None])
    def test_failed_initialization_releases_namespace(self, ip):
        with self.assertRaises(OSError):
            network.setup()
        self.assertEqual(ip.call_args_list[-1], call('netns', 'delete', network.NAMESPACE))
