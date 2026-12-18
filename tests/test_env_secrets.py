"""T11a: no secret values in container environments; secrets come from files."""
from pathlib import Path
import re
import unittest

from test_socket_proxy import COMPOSE, list_items, service_block

ROOT = Path(__file__).resolve().parents[1]
MONITORING = ROOT / 'docker-compose.monitoring.yml'
TELEGRAF_CONF = ROOT / 'telegraf' / 'telegraf.conf'
CI = ROOT / '.github' / 'workflows' / 'mqtt2influx-ci.yml'
SECRETISH = re.compile(r'(PASS|PASSWORD|_PW|TOKEN|SECRET|API_?KEY)', re.I)


def env_entries(text):
    """NAME/value pairs under any `environment:` block, list (`- A=b`) or map (`A: b`) style."""
    out = []
    in_env = False
    for line in text.splitlines():
        if re.match(r'^\s{4}environment:\s*$', line):
            in_env = True
            continue
        if in_env:
            m = (re.match(r'^\s{6}-\s*"?([A-Za-z_][A-Za-z0-9_]*)=(.*?)"?\s*$', line)
                 or re.match(r'^\s{6}([A-Za-z_][A-Za-z0-9_]*):\s*"?(.*?)"?\s*$', line))
            if m:
                out.append((m.group(1), m.group(2)))
                continue
            if line.strip() and not line.strip().startswith('#'):
                in_env = False
    return out


def top_level_secret_file(name):
    text = COMPOSE.read_text(encoding='utf-8')
    m = re.search(rf'^ {{2}}{re.escape(name)}:\s*\n\s{{4}}file:\s*(\S+)\s*$', text, re.M)
    return m.group(1) if m else None


class NoSecretsInEnvironment(unittest.TestCase):
    def test_no_secret_named_env_vars_except_file_pointers(self):
        for path in (COMPOSE, MONITORING):
            for name, value in env_entries(path.read_text(encoding='utf-8')):
                if SECRETISH.search(name):
                    self.assertTrue(name.endswith('_FILE'), f'{path.name}: {name} carries a secret value')
                    self.assertTrue(value.startswith('/run/secrets/'), f'{path.name}: {name}={value}')

    def test_no_secret_interpolation_from_dotenv(self):
        for path in (COMPOSE, MONITORING):
            for var in re.findall(r'\$\{([A-Za-z_][A-Za-z0-9_]*)', path.read_text(encoding='utf-8')):
                self.assertNotRegex(var, SECRETISH, f'{path.name} interpolates ${{{var}}} from .env')


class Grafana(unittest.TestCase):
    def setUp(self):
        self.block = service_block('grafana')
        self.assertIsNotNone(self.block)

    def test_admin_password_from_file(self):
        env = dict(env_entries('    environment:\n' + self.block.split('    environment:\n', 1)[1]))
        self.assertEqual(env.get('GF_SECURITY_ADMIN_PASSWORD__FILE'), '/run/secrets/grafana_admin_password')
        self.assertNotIn('GF_SECURITY_ADMIN_PASSWORD', env)

    def test_secret_attached_and_declared(self):
        self.assertIn('grafana_admin_password', list_items(self.block, 'secrets'))
        self.assertIn('influx_grafana_password', list_items(self.block, 'secrets'))
        self.assertEqual(top_level_secret_file('grafana_admin_password'), './secrets/grafana_admin_password')


class Telegraf(unittest.TestCase):
    def setUp(self):
        self.block = service_block('telegraf')
        self.assertIsNotNone(self.block)

    def test_no_password_in_environment(self):
        self.assertNotIn('MQTT_PW', self.block)

    def test_secret_attached_and_declared(self):
        self.assertEqual(list_items(self.block, 'secrets'), ['mqtt_telegraf_pub_password'])
        self.assertEqual(top_level_secret_file('mqtt_telegraf_pub_password'), './secrets/mqtt_telegraf_pub_password')

    def test_no_entrypoint_override(self):
        self.assertNotIn('entrypoint', self.block)
        self.assertFalse((ROOT / 'telegraf' / 'entrypoint-with-secrets.sh').exists())

    def test_t10_hardening_untouched(self):
        self.assertIn('socket-proxy:/var/run/socket-proxy:ro', list_items(self.block, 'volumes'))
        self.assertEqual(list_items(self.block, 'group_add'), ['2375'])
        self.assertNotIn('docker.sock:/var/run/docker.sock', self.block)

    def test_config_reads_password_from_docker_secret_store(self):
        conf = TELEGRAF_CONF.read_text(encoding='utf-8')
        self.assertRegex(conf, r'(?m)^\[\[secretstores\.docker\]\]\s*\n\s*id\s*=\s*"docker_secretstore"\s*$')
        self.assertRegex(conf, r'(?m)^\s*password\s*=\s*"@\{docker_secretstore:mqtt_telegraf_pub_password\}"\s*$')
        self.assertNotIn('MQTT_PW', conf)


class CiWorkflow(unittest.TestCase):
    def test_ci_no_longer_needs_secret_placeholders(self):
        text = CI.read_text(encoding='utf-8')
        self.assertNotIn('GF_ADMIN_PASSWORD', text)
        self.assertNotIn('MQTT_PW', text)


if __name__ == '__main__':
    unittest.main()
