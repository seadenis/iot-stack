"""F4-6: version updates come as Dependabot pull requests, actions are pinned by commit."""
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[1]
CONFIG = (ROOT / '.github' / 'dependabot.yml').read_text(encoding='utf-8')


def section(ecosystem):
    parts = re.split(r'(?m)^  - package-ecosystem: ', CONFIG)[1:]
    found = [p for p in parts if p.splitlines()[0].strip() == ecosystem]
    if len(found) != 1:
        raise AssertionError(f'{ecosystem}: {len(found)} sections')
    return found[0]


class Dependabot(unittest.TestCase):
    def test_every_kind_of_version_is_watched(self):
        for name in ('docker', 'pip', 'github-actions'):
            with self.subTest(name):
                self.assertIn('interval: monthly', section(name))

    def test_service_images_are_checked_weekly(self):
        # Grafana 13.4.1 (critical fix) was out for five days before anybody noticed it.
        self.assertIn('interval: weekly', section('docker-compose'))

    def test_every_dockerfile_is_watched(self):
        for path in ROOT.glob('*/Dockerfile'):
            self.assertIn(f'- /{path.parent.name}\n', section('docker'))

    def test_major_image_versions_are_not_proposed(self):
        self.assertRegex(section('docker-compose'),
                         r'dependency-name: "\*"\n\s+update-types: \["version-update:semver-major"\]')

    def test_nginx_stays_on_the_stable_branch(self):
        self.assertRegex(section('docker-compose'),
                         r'dependency-name: nginx\n\s+update-types: \["version-update:semver-minor"\]')
        minor = re.search(r'image: nginx:1\.(\d+)\.', (ROOT / 'docker-compose.yml').read_text(encoding='utf-8')).group(1)
        self.assertEqual(int(minor) % 2, 0)

    def test_versions_shared_with_infrastructure_are_left_to_people(self):
        for name in ('paho-mqtt', 'influxdb'):
            self.assertRegex(section('pip'), rf'(?m)^      - dependency-name: {name}$')

    def test_actions_are_pinned_by_commit_with_a_version_comment(self):
        for path in (ROOT / '.github' / 'workflows').glob('*.yml'):
            for ref in re.findall(r'uses: (.+)', path.read_text(encoding='utf-8')):
                with self.subTest(path.name, ref=ref):
                    self.assertRegex(ref, r'^[\w./-]+@[0-9a-f]{40}  # v\d+\.\d+\.\d+$')


if __name__ == '__main__':
    unittest.main()
