"""T11a: no secret values in container environments; secrets come from files."""
from pathlib import Path
import os
import re
import stat
import subprocess
import tempfile
import unittest

from test_socket_proxy import COMPOSE, list_items, service_block

ROOT = Path(__file__).resolve().parents[1]
MONITORING = ROOT / 'docker-compose.monitoring.yml'
TELEGRAF_CONF = ROOT / 'telegraf' / 'telegraf.conf'
ENTRYPOINT = ROOT / 'telegraf' / 'entrypoint-with-secrets.sh'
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

    def test_entrypoint_script_mounted_read_only(self):
        self.assertIn('./telegraf/entrypoint-with-secrets.sh:/usr/local/bin/telegraf-entrypoint.sh:ro',
                      list_items(self.block, 'volumes'))
        self.assertRegex(self.block, r'(?m)^\s{4}entrypoint:\s*\[\s*"/bin/sh",\s*"/usr/local/bin/telegraf-entrypoint.sh"\s*\]\s*$')

    def test_t10_hardening_untouched(self):
        self.assertIn('socket-proxy:/var/run/socket-proxy:ro', list_items(self.block, 'volumes'))
        self.assertEqual(list_items(self.block, 'group_add'), ['2375'])
        self.assertNotIn('docker.sock:/var/run/docker.sock', self.block)

    def test_config_still_reads_mqtt_pw_variable(self):
        self.assertRegex(TELEGRAF_CONF.read_text(encoding='utf-8'), r'(?m)^\s*password\s*=\s*"\$\{?MQTT_PW\}?"\s*$')


class TelegrafEntrypoint(unittest.TestCase):
    """Run the entrypoint with /run/secrets redirected and a fake telegraf binary."""

    def run_entrypoint(self, secret_content):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            secrets = tmp / 'secrets'
            secrets.mkdir()
            if secret_content is not None:
                (secrets / 'mqtt_telegraf_pub_password').write_text(secret_content, encoding='utf-8')
            bindir = tmp / 'bin'
            bindir.mkdir()
            fake = bindir / 'telegraf'
            fake.write_text('#!/bin/sh\nprintf "LEN=%s ARGS=%s\\n" "${#MQTT_PW}" "$*"\n', encoding='utf-8')
            fake.chmod(fake.stat().st_mode | stat.S_IEXEC)
            script = tmp / 'entry.sh'
            script.write_text(ENTRYPOINT.read_text(encoding='utf-8').replace('/run/secrets/', f'{secrets}/'),
                              encoding='utf-8')
            env = {'PATH': f'{bindir}:/usr/bin:/bin'}
            return subprocess.run(['sh', str(script)], capture_output=True, text=True, env=env, timeout=20)

    def test_exports_password_without_trailing_newline(self):
        r = self.run_entrypoint('a' * 64 + '\n')
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn('LEN=64 ', r.stdout)
        self.assertIn('--config /etc/telegraf/telegraf.conf', r.stdout)

    def test_missing_secret_fails_before_exec(self):
        r = self.run_entrypoint(None)
        self.assertNotEqual(r.returncode, 0)
        self.assertNotIn('LEN=', r.stdout)

    def test_empty_secret_fails_before_exec(self):
        r = self.run_entrypoint('')
        self.assertNotEqual(r.returncode, 0)
        self.assertNotIn('LEN=', r.stdout)

    def test_script_does_not_echo_secret(self):
        text = ENTRYPOINT.read_text(encoding='utf-8')
        self.assertNotRegex(text, r'set\s+-[a-z]*x')
        self.assertNotRegex(text, r'echo[^\n]*\$MQTT_PW')


class CiWorkflow(unittest.TestCase):
    def test_ci_no_longer_needs_secret_placeholders(self):
        text = CI.read_text(encoding='utf-8')
        self.assertNotIn('GF_ADMIN_PASSWORD', text)
        self.assertNotIn('MQTT_PW', text)


if __name__ == '__main__':
    unittest.main()
