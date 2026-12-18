"""T11b: no-new-privileges everywhere, a healthcheck in every container, plain MQTT on loopback only."""
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[1]
FILES = ('docker-compose.yml', 'docker-compose.monitoring.yml')
CONFS = {'telegraf': ('telegraf.conf', 'system'), 'telegraf-monitoring': ('monitoring.conf', 'dansu_tm_internal_agent')}
PULSE = '/tmp/telegraf-pulse'


def services():
    """{name: block text} for the top-level services of both compose files (stdlib only)."""
    out = {}
    for name in FILES:
        section = re.split(r'^services:\s*$', (ROOT / name).read_text(encoding='utf-8'), flags=re.M)[1]
        section = re.split(r'^[a-z]', section, flags=re.M)[0]
        parts = re.split(r'^  ([a-z0-9-]+):[ \t]*$', section, flags=re.M)
        out.update(zip(parts[1::2], parts[2::2]))
    return out


def sub_block(block, key):
    m = re.search(rf'^    {key}:[ \t]*\n((?:(?:      .*|\s*)\n?)+)', block, re.M)
    return m.group(1) if m else ''


class Hardening(unittest.TestCase):
    def setUp(self):
        self.services = services()

    def test_all_services_seen(self):
        self.assertEqual(set(self.services), {'mosquitto', 'influxdb', 'mqtt2influx', 'kapacitor', 'grafana', 'nginx',
                                              'socket-proxy', 'telegraf', 'telegraf-monitoring', 'stack-probe'})

    def test_no_new_privileges(self):
        for name, block in self.services.items():
            self.assertEqual(len(re.findall(r'^    security_opt:', block, re.M)), 1, name)
            self.assertIn('- no-new-privileges:true', sub_block(block, 'security_opt'), name)

    def test_init_only_for_python_services(self):
        # they ignore SIGTERM as pid 1; telegraf runs with pid: host, the daemons handle signals themselves
        got = {n for n, b in self.services.items() if re.search(r'^    init: true\s*$', b, re.M)}
        self.assertEqual(got, {'mqtt2influx', 'stack-probe'})

    def test_every_service_has_a_healthcheck(self):
        for name, block in self.services.items():
            hc = sub_block(block, 'healthcheck')
            self.assertRegex(hc, r'(?m)^      test: \[', name)
            for key in ('interval', 'timeout', 'retries'):
                self.assertRegex(hc, rf'(?m)^      {key}: ', f'{name}: {key}')

    def test_new_healthchecks(self):
        expected = {
            'mosquitto': '["CMD", "nc", "-z", "-w", "2", "127.0.0.1", "1883"]',
            'nginx': '["CMD", "wget", "-q", "-T", "3", "-O", "/dev/null", "http://127.0.0.1:8080/nginx_status"]',
            'grafana': '["CMD", "wget", "-q", "-T", "3", "-O", "/dev/null", "http://127.0.0.1:3000/api/health"]',
            'mqtt2influx': '''["CMD", "grep", "-qE", ":075B 01 ", "/proc/net/tcp"]''',
            'telegraf': f'["CMD-SHELL", "find {PULSE} -mmin -3 | grep -q ."]',
            'telegraf-monitoring': f'["CMD-SHELL", "find {PULSE} -mmin -3 | grep -q ."]',
        }
        for name, test in expected.items():
            hc = sub_block(self.services[name], 'healthcheck')
            self.assertIn(f'test: {test}', hc, name)
            # the deploy waits 90 s for healthy; start_period gives 5 s probes while starting
            self.assertIn('interval: 1m', hc, name)
            self.assertIn('timeout: 5s', hc, name)
            self.assertIn('retries: 3', hc, name)
            self.assertIn('start_period: 60s', hc, name)


class MqttTcpPattern(unittest.TestCase):
    """The mqtt2influx probe looks for an ESTABLISHED connection to remote port 1883 (0x075B)."""
    HEAD = '  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n'

    def matches(self, row):
        pattern = re.search(r'"grep", "-qE", "([^"]+)"', services()['mqtt2influx']).group(1)
        return re.search(pattern, self.HEAD + row) is not None

    def test_pattern(self):
        self.assertTrue(self.matches('   1: 060012AC:9C40 020012AC:075B 01 00000000:00000000 02:0 0 0 1\n'))
        self.assertFalse(self.matches('   1: 060012AC:9C40 020012AC:075B 02 00000000:00000000 02:0 0 0 1\n'), 'SYN_SENT')
        self.assertFalse(self.matches('   1: 060012AC:9C40 020012AC:1F96 01 00000000:00000000 02:0 0 0 1\n'), 'influx')
        self.assertFalse(self.matches(''))


class MqttPort(unittest.TestCase):
    def test_plain_mqtt_on_loopback_tls_public(self):
        ports = re.findall(r'^      - "([^"]+)"', sub_block(services()['mosquitto'], 'ports'), re.M)
        self.assertEqual(ports, ['127.0.0.1:1883:1883', '0.0.0.0:8883:8883', '0.0.0.0:8884:8884'])


class TelegrafPulse(unittest.TestCase):
    def test_bounded_single_metric_file_output(self):
        for service, (conf, metric) in CONFS.items():
            text = (ROOT / 'telegraf' / conf).read_text(encoding='utf-8')
            blocks = re.findall(r'^\[\[outputs\.file\]\]\n((?:(?!\[).*\n?)*)', text, re.M)
            self.assertEqual(len(blocks), 1, conf)
            b = blocks[0]
            self.assertRegex(b, rf'(?m)^\s*files\s*=\s*\["{PULSE}"\]$', service)
            self.assertRegex(b, rf'(?m)^\s*namepass\s*=\s*\["{metric}"\]$', service)
            self.assertRegex(b, r'(?m)^\s*rotation_max_size\s*=\s*"64KB"$', service)
            self.assertRegex(b, r'(?m)^\s*rotation_max_archives\s*=\s*1$', service)
            self.assertRegex(b, r'(?m)^\s*data_format\s*=\s*"influx"$', service)


if __name__ == '__main__':
    unittest.main()
