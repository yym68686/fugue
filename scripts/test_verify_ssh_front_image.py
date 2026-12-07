import copy
from pathlib import Path
import unittest
from unittest import mock

from scripts import verify_ssh_front_image as artifact
from scripts import verify_ssh_front_transport as transport


class SSHFrontArtifactTest(unittest.TestCase):
    def test_front_acceptance_rechecks_shared_image_loader_changes(self):
        workflow = (Path(__file__).resolve().parent.parent / '.github/workflows/ci.yml').read_text()
        selection = workflow.split('Select SSH front artifact changes', 1)[1].split('uses: docker/setup-buildx-action', 1)[0]
        for path in ('scripts/verify_ssh_front_transport.py', 'scripts/verify_managed_ssh_image.py', 'scripts/test_verify_managed_ssh_image.py'):
            self.assertIn(path, selection)

    def test_transport_pods_use_an_explicit_account_before_admission(self):
        resources = transport.fixture_resources('fixture', 'test-control-plane', 29000)
        available = set()
        for resource in resources:
            if resource['kind'] == 'ServiceAccount':
                available.add((resource['metadata']['namespace'], resource['metadata']['name']))
                self.assertIs(resource['automountServiceAccountToken'], False)
            if resource['kind'] == 'Pod':
                identity = (resource['metadata']['namespace'], resource['spec']['serviceAccountName'])
                self.assertIn(identity, available)
                self.assertIs(resource['spec']['automountServiceAccountToken'], False)
        pods = {item['metadata']['name']: item for item in resources if item['kind'] == 'Pod'}
        self.assertEqual(set(pods), {'previous', 'candidate', 'successor'})
        self.assertIs(pods['previous']['spec']['hostNetwork'], True)
        self.assertIs(pods['candidate']['spec']['hostNetwork'], False)
        self.assertIs(pods['successor']['spec']['hostNetwork'], False)

    def test_requires_exact_front_entrypoint_source_and_platform(self):
        source='a'*40
        metadata={'Os':'linux','Architecture':'amd64','Config':{'Labels':{'org.opencontainers.image.revision':source},'Entrypoint':['/usr/local/bin/fugue-ssh-front']}}
        self.assertEqual(artifact.validate_metadata(metadata,source),'amd64')
        for field,value in [('Os','darwin'),('Architecture','386'),('Config',{})]:
            changed=copy.deepcopy(metadata)
            changed[field]=value
            with self.assertRaises(ValueError):artifact.validate_metadata(changed,source)
        with self.assertRaises(ValueError):artifact.validate_metadata(metadata,'b'*40)
        image='registry.example/front@sha256:'+'b'*64
        with self.assertRaises(ValueError):artifact.validate_metadata(metadata,source,image)
        metadata['RepoDigests']=[image]
        self.assertEqual(artifact.validate_metadata(metadata,source,image),'amd64')

    def test_refuses_mutable_or_local_only_artifacts_before_execution(self):
        with mock.patch.object(artifact,'run') as execute:
            for image in ['example/ssh:latest','sha256:'+'a'*64,'example/ssh@sha256:bad']:
                with self.assertRaises(ValueError):artifact.verify(image,'b'*40)
            execute.assert_not_called()


if __name__=='__main__':
    unittest.main()
