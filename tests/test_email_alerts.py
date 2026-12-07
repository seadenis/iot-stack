"""T17: e-mail channel for alerts that must reach the owner when home (and its MQTT bridge) is down."""
from pathlib import Path
import os
import re
import stat
import subprocess
import tempfile
import tomllib
import unittest

ROOT = Path(__file__).resolve().parents[1]
TASKS = ROOT / 'kapacitor' / 'tasks'
NEW_TASKS = {
    'home_power': "'wb-gpio/EXT1_IN11'",
    'isp_mmt': "'pi/RTT_Home'",
    'isp_mts_neighbor': "'pi/RTT_Home_MTS'",
    'home_ups': "'nut/on_battery'",
}
EMAIL_TASKS = ['home_deadman', *NEW_TASKS]


def tick(name):
    return (TASKS / f'{name}.tick').read_text(encoding='utf-8')


def compose_service(name):
    text = (ROOT / 'docker-compose.yml').read_text(encoding='utf-8')
    m = re.search(rf'(?ms)^  {name}:\n(.*?)(?=^  \S|^\S)', text)
    assert m, name
    return m[1]


class KapacitorSmtp(unittest.TestCase):
    def setUp(self):
        self.conf = tomllib.loads((ROOT / 'kapacitor.conf').read_text(encoding='utf-8'))
        self.smtp = self.conf['smtp']

    def test_disabled_by_default_enabled_only_by_entrypoint(self):
        self.assertIs(self.smtp['enabled'], False)

    def test_starttls_with_verification(self):
        # Kapacitor 1.8.6 does not speak implicit TLS on 465 (connection hangs); 587 upgrades via STARTTLS.
        self.assertEqual(self.smtp['host'], 'smtp.yandex.ru')
        self.assertEqual(self.smtp['port'], 587)
        self.assertIs(self.smtp.get('no-verify', False), False)

    def test_addresses_and_no_password_in_file(self):
        self.assertRegex(self.smtp['from'], r'^[^@\s]+@[^@\s]+\.[a-z]+$')
        self.assertEqual(self.smtp['username'], self.smtp['from'])
        self.assertTrue(self.smtp['to'])
        self.assertNotIn('password', self.smtp)

    def test_not_global_and_state_changes_only(self):
        self.assertIs(self.smtp['global'], False)
        self.assertIs(self.smtp['state-changes-only'], True)


class Entrypoint(unittest.TestCase):
    """Run the entrypoint with a fake secrets dir and a fake kapacitord that dumps its env."""

    def run_ep(self, smtp_content):
        with tempfile.TemporaryDirectory() as d:
            d = Path(d)
            sec = d / 'secrets'
            sec.mkdir()
            (sec / 'kapacitor_influx_password').write_text('influx-pw\n')
            (sec / 'kapacitor_mqtt_password').write_text('mqtt-pw\n')
            if smtp_content is not None:
                (sec / 'kapacitor_smtp_password').write_text(smtp_content)
            fake = d / 'bin'
            fake.mkdir()
            kd = fake / 'kapacitord'
            kd.write_text('#!/bin/sh\nenv | grep "^KAPACITOR_SMTP_" | sort\n')
            kd.chmod(kd.stat().st_mode | stat.S_IEXEC)
            env = {'PATH': f'{fake}:/usr/bin:/bin', 'KAPACITOR_SECRETS_DIR': str(sec)}
            p = subprocess.run(['sh', str(ROOT / 'kapacitor-entrypoint-with-secrets.sh')],
                               env=env, capture_output=True, text=True, timeout=20)
            return p

    def test_secret_present_enables_smtp(self):
        p = self.run_ep('app-pw\n')
        self.assertEqual(p.returncode, 0, p.stderr)
        self.assertIn('KAPACITOR_SMTP_ENABLED=true', p.stdout)
        self.assertIn('KAPACITOR_SMTP_PASSWORD=app-pw', p.stdout)
        self.assertNotIn('app-pw', p.stderr)

    def test_empty_secret_disables_smtp(self):
        p = self.run_ep('')
        self.assertEqual(p.returncode, 0, p.stderr)
        self.assertIn('KAPACITOR_SMTP_ENABLED=false', p.stdout)
        self.assertNotIn('KAPACITOR_SMTP_PASSWORD', p.stdout)

    def test_missing_secret_disables_smtp(self):
        p = self.run_ep(None)
        self.assertEqual(p.returncode, 0, p.stderr)
        self.assertIn('KAPACITOR_SMTP_ENABLED=false', p.stdout)

    def test_entrypoint_never_echoes_secrets(self):
        text = (ROOT / 'kapacitor-entrypoint-with-secrets.sh').read_text(encoding='utf-8')
        self.assertNotRegex(text, r'(?m)^\s*(echo|printf)[^\n]*PASSWORD')
        self.assertNotIn('set -x', text)


class Compose(unittest.TestCase):
    def test_kapacitor_gets_smtp_secret(self):
        svc = compose_service('kapacitor')
        self.assertRegex(svc, r'(?m)^\s+- kapacitor_smtp_password\s*$')
        text = (ROOT / 'docker-compose.yml').read_text(encoding='utf-8')
        self.assertRegex(text, r'(?m)^  kapacitor_smtp_password:\n\s+file: \./secrets/kapacitor_smtp_password\s*$')


class Ticks(unittest.TestCase):
    def test_new_tasks_exist_and_query_right_series(self):
        for name, needle in NEW_TASKS.items():
            with self.subTest(task=name):
                t = tick(name)
                self.assertRegex(t, r'(?m)^dbrp "\w+"\."\w+"\s*$')
                self.assertIn(needle, t)
                self.assertIn('|alert()', t)
                self.assertIn(f".id('dansu_{name}')", t)

    def test_email_tasks_route_to_email_log_and_mqtt(self):
        for name in EMAIL_TASKS:
            with self.subTest(task=name):
                t = tick(name)
                self.assertRegex(t, r'\.email\(\)')
                self.assertIn('.stateChangesOnly()', t)
                self.assertIn(f".log('/var/lib/kapacitor/dansu_{name}-alert.log')", t)
                self.assertIn(f".mqtt('dansu/alerts/monitoring/{name}')", t)
                self.assertIn(".brokerName('home-alerts')", t)

    def test_email_body_is_readable_not_json(self):
        # Without .details() Kapacitor mails the whole alert as JSON (seen 02.12.2026).
        for name in EMAIL_TASKS:
            with self.subTest(task=name):
                m = re.search(r"\.details\('(.*?)'\)\n", tick(name), re.S)
                self.assertTrue(m, 'no .details()')
                body = m[1]
                for part in ('{{ .Message }}', '{{ .Level }}', '{{ .TaskName }}', '<br>', 'UTC'):
                    self.assertIn(part, body)
                self.assertRegex(body, r'\{\{ \.Time\.UTC\.Format "[^"]+" \}\}')

    def test_messages_are_russian_and_say_restored(self):
        for name in NEW_TASKS:
            with self.subTest(task=name):
                msg = re.search(r"\.message\('(.*?)'\)\n", tick(name), re.S)
                self.assertTrue(msg)
                self.assertRegex(msg[1], r'[А-Яа-я]')
                self.assertIn('OK', msg[1])

    def test_mqtt_data_tasks_use_autogen_and_no_client_id(self):
        for name in ('home_power', 'isp_mmt', 'isp_mts_neighbor'):
            with self.subTest(task=name):
                t = tick(name)
                self.assertIn('dbrp "mqtt_data"."autogen"', t)
                self.assertIn('"mqtt_data"."autogen"."mqtt_data"', t)
                self.assertNotRegex(t, r'wb_[A-Z0-9]{6,}')

    def test_power_alert_on_zero(self):
        t = tick('home_power')
        self.assertRegex(t, r'\.crit\(lambda:\s*"power"\s*<\s*0\.5\s*\)')
        # 02.12.2026: a 36 s outage was missed with last() over 7d; min() over 3m / every 30s catches blips.
        self.assertIn('min("value_f") AS "power"', t)
        self.assertIn('.period(3m)', t)
        self.assertIn('.every(30s)', t)

    def test_isp_alerts_need_whole_window_failed(self):
        mmt, mts = tick('isp_mmt'), tick('isp_mts_neighbor')
        self.assertIn(".period(10m)", mmt)
        self.assertRegex(mmt, r'"min_rtt"\s*>=\s*10000')
        self.assertRegex(mmt, r'"n"\s*>=\s*2')
        self.assertIn('.period(5m)', mts)
        self.assertRegex(mts, r'"max_rtt"\s*<\s*0')
        self.assertRegex(mts, r'"n"\s*>=\s*3')

    def test_ups_alert_joins_one_publish_run(self):
        t = tick('home_ups')
        for ch in ('nut/on_battery', 'nut/charge', 'nut/runtime_min'):
            self.assertIn(f"'{ch}'", t)
        self.assertRegex(t, r"\|join\(ch, rt\)\s+\.as\('ob', 'ch', 'rt'\)\s+\.tolerance\(1m\)")
        self.assertRegex(t, r'\.warn\(lambda:\s*"ob\.v" > 0\.5\)')
        self.assertRegex(t, r'\.crit\(lambda:\s*"ob\.v" > 0\.5 AND \("ch\.v" < 50\.0 OR "rt\.v" < 8\.0\)\)')
        msg = re.search(r"\.message\('(.*?)'\)\n", t, re.S)[1]
        self.assertIn('index .Fields "ch.v"', msg)
        self.assertIn('index .Fields "rt.v"', msg)

    def test_no_tcp_probe_task(self):
        # Owner decision 02.12.2026: no inbound TCP checks from the VPS (Giga ACL stays closed to it).
        self.assertFalse((TASKS / 'home_tcp.tick').exists())


if __name__ == '__main__':
    unittest.main()
