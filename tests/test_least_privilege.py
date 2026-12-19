"""T11c: read-only root filesystem and no capabilities where the image allows it."""
import re
import unittest

from test_container_hardening import services, sub_block

# service -> tmpfs entries; writable state lives only in these and in named volumes
LOCKED = {
    'socket-proxy': [],
    'mqtt2influx': [],
    'telegraf': ['/tmp:size=8m,mode=1777'],
    'telegraf-monitoring': ['/tmp:size=8m,mode=1777'],
    'grafana': ['/tmp:size=32m,mode=1777'],  # plugin sockets
    'stack-probe': ['/tmp:size=16m,mode=1777'],
}
# the only capabilities any locked service gets back
CAPS = {'stack-probe': {'DAC_READ_SEARCH', 'CHOWN', 'SETUID', 'SETGID'}}
# not yet: T11c-2 (nginx, mosquitto, kapacitor) and T11c-influx
PENDING = {'nginx', 'mosquitto', 'kapacitor', 'influxdb'}


def items(block, key):
    return re.findall(r'^      - (\S+)\s*$', sub_block(block, key), re.M)


class LeastPrivilege(unittest.TestCase):
    def setUp(self):
        self.services = services()

    def test_every_service_is_locked_or_explicitly_pending(self):
        self.assertEqual(set(self.services), set(LOCKED) | PENDING)

    def test_read_only_root(self):
        for name in LOCKED:
            self.assertEqual(len(re.findall(r'^    read_only: true\s*$', self.services[name], re.M)), 1, name)

    def test_capabilities(self):
        for name in LOCKED:
            self.assertEqual(items(self.services[name], 'cap_drop'), ['ALL'], name)
            self.assertEqual(set(items(self.services[name], 'cap_add')), CAPS.get(name, set()), name)

    def test_tmpfs_is_size_limited(self):
        for name, expected in LOCKED.items():
            self.assertEqual(items(self.services[name], 'tmpfs'), expected, name)

    def test_healthcheck_pulse_is_writable(self):
        for name in ('telegraf', 'telegraf-monitoring'):
            self.assertIn('/tmp/telegraf-pulse', self.services[name])
            self.assertTrue(items(self.services[name], 'tmpfs')[0].startswith('/tmp:'))


if __name__ == '__main__':
    unittest.main()
