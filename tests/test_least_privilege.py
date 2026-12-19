"""T11c: read-only root filesystem and no capabilities where the image allows it."""
import re
import unittest
from pathlib import Path

from test_container_hardening import services, sub_block

ROOT = Path(__file__).resolve().parents[1]

# service -> tmpfs entries; writable state lives only in these and in named volumes
LOCKED = {
    'socket-proxy': [],
    'mqtt2influx': [],
    'telegraf': ['/tmp:size=8m,mode=1777'],
    'telegraf-monitoring': ['/tmp:size=8m,mode=1777'],
    'grafana': ['/tmp:size=128m,mode=1777'],  # plugin sockets and downloads
    'stack-probe': ['/tmp:size=16m,mode=1777'],
    'nginx': ['/run:size=1m,mode=755'],
    'mosquitto': ['/tmp:size=4m,mode=1777'],  # the deploy role keeps short-lived client configs here
    'kapacitor': ['/tmp:size=8m,mode=1777', '/replay:size=8m,mode=700'],
    'influxdb': ['/tmp:size=16m,mode=1777'],
}
# the only capabilities any locked service gets back
CAPS = {
    'stack-probe': {'DAC_READ_SEARCH', 'CHOWN', 'SETUID', 'SETGID'},
    # root master: TLS key of uid 1883, log owned by uid 101 after a reopen, cache dirs, workers as uid 101
    'nginx': {'CHOWN', 'DAC_OVERRIDE', 'SETUID', 'SETGID'},
    'kapacitor': {'DAC_OVERRIDE'},  # root process, data volume owned by uid 999
}
# explicit `user:` of locked services; the others run as their image user, None = key absent
USERS = {'socket-proxy': '"0:2375"', 'telegraf': 'telegraf', 'telegraf-monitoring': 'telegraf',
         'mosquitto': '"1883:1883"',
         'influxdb': '"0:0"'}  # owns every data file, so it needs no capability
# host namespaces only telegraf needs (host metrics); docker.sock only behind the proxy
NAMESPACES = {'telegraf': {'network_mode: host', 'pid: host', 'userns_mode: host'}, 'socket-proxy': {'network_mode: none'}}


def uncommented(block):
    return '\n'.join(re.sub(r'\s+#.*$', '', x) for x in block.splitlines() if not x.lstrip().startswith('#'))


def items(block, key):
    """Entries of a block-style list; any other way to write the key is an error, not an empty list."""
    block = uncommented(block)
    declared = re.findall(rf'^    ["\']?{key}["\']?\s*:(.*)$', block, re.M)
    if not declared:
        return []
    if [x.strip() for x in declared] != ['']:
        raise AssertionError(f'{key} must be one block-style list')
    lines = [x for x in sub_block(block, key).splitlines() if x.strip()]
    if not lines or not all(re.fullmatch(r'      - [^\s"\'\[{&*]\S*', x) for x in lines):
        raise AssertionError(f'{key}: unexpected entry in {lines}')
    return [x.strip()[2:] for x in lines]


class LeastPrivilege(unittest.TestCase):
    def setUp(self):
        self.services = services()

    def test_every_service_is_locked(self):
        self.assertEqual(set(self.services), set(LOCKED))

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

    def test_no_other_way_to_regain_privileges(self):
        for name in LOCKED:
            block = uncommented(self.services[name])
            keys = re.findall(r'^    ["\']?([A-Za-z_]+|<<)["\']?\s*:', block, re.M)
            self.assertEqual(len(keys), len(set(keys)), f'{name}: duplicate key')
            for key in ('privileged', 'devices', 'device_cgroup_rules', 'extends', 'cgroup_parent', 'ipc', '<<'):
                self.assertNotIn(key, keys, name)
            self.assertEqual(items(block, 'security_opt'), ['no-new-privileges:true'], name)
            user = re.search(r'^    user:\s*(\S+)\s*$', block, re.M)
            self.assertEqual(user.group(1) if user else None, USERS.get(name), f'{name}: user')
            spaces = set(re.findall(r'^    ((?:network_mode|pid|userns_mode|uts|cgroup): \S+)', block, re.M))
            self.assertEqual(spaces, NAMESPACES.get(name, set()), name)
            self.assertEqual('docker.sock:' in block, name == 'socket-proxy', f'{name}: docker.sock')

    def test_weakened_files_are_caught(self):
        """Mutations from the review: each must fail at least one check."""
        for name, extra in (('grafana', "    privileged: true\n"), ('grafana', "    user: '0'\n"),
                            ('grafana', '    cap_add: [SYS_ADMIN]\n'), ('grafana', '    cap_add:\n      - SYS_ADMIN # why\n'),
                            ('telegraf', '    cap_add:\n      - "SYS_ADMIN"\n'), ('mqtt2influx', '    pid: host\n'),
                            ('grafana', '    devices:\n      - /dev/mem\n'),
                            ('mosquitto', '    cap_add:\n      - NET_ADMIN\n'), ('nginx', '    privileged: true\n')):
            broken = LeastPrivilege('test_capabilities')
            broken.services = dict(self.services, **{name: extra + self.services[name]})
            with self.assertRaises(AssertionError, msg=f'{name}: {extra!r} not caught'):
                broken.test_capabilities()
                broken.test_no_other_way_to_regain_privileges()

    def test_exact_mounts(self):
        """The whole list: an extra host path is a way out even when it is mounted read-only."""
        certs = '/etc/letsencrypt/live/dansu1.ru'
        for name, expected in (
                # no secrets: nothing inside the container reads them
                ('influxdb', {'influxdb-data:/var/lib/influxdb', './influxdb/backup:/backup',
                              './influxdb/init-scripts:/docker-entrypoint-initdb.d:ro',
                              './influxdb/etc:/etc/influxdb:ro'}),
                ('nginx', {'./nginx/conf.d:/etc/nginx/conf.d:ro', '/etc/letsencrypt:/etc/letsencrypt:ro',
                           '/var/log/dansu-nginx/access.log:/var/log/nginx/access.log', 'nginx-cache:/var/cache/nginx'}),
                ('mosquitto', {'./mosquitto/mosquitto.conf:/mosquitto/config/mosquitto.conf:ro',
                               './mosquitto/config/passwd:/mosquitto/config/passwd',
                               './mosquitto/client-ca.crt:/mosquitto/config/client-ca.crt:ro',
                               'mosquitto-data:/mosquitto/data', 'mosquitto-log:/mosquitto/log',
                               f'{certs}/fullchain.pem:/mosquitto/certs/fullchain.pem:ro',
                               f'{certs}/privkey.pem:/mosquitto/certs/privkey.pem:ro'}),
                ('kapacitor', {'kapacitor-data:/var/lib/kapacitor', './kapacitor.conf:/etc/kapacitor/kapacitor.conf:ro',
                               './kapacitor/tasks:/etc/kapacitor/load/tasks:ro',
                               './kapacitor-entrypoint-with-secrets.sh:/usr/local/bin/kapacitor-entrypoint-with-secrets.sh:ro'})):
            mounts = items(self.services[name], 'volumes')
            self.assertEqual(len(mounts), len(set(mounts)), name)
            self.assertEqual(set(mounts), expected, name)

    def test_nginx_cache_is_a_declared_named_volume(self):
        self.assertIn('nginx-cache:/var/cache/nginx', items(self.services['nginx'], 'volumes'))
        self.assertRegex((ROOT / 'docker-compose.yml').read_text(), r'(?m)^volumes:\n(?:  [\w-]+:\n)*  nginx-cache:\n')

    def test_healthcheck_pulse_is_writable(self):
        for name in ('telegraf', 'telegraf-monitoring'):
            self.assertIn('/tmp/telegraf-pulse', self.services[name])
            self.assertTrue(items(self.services[name], 'tmpfs')[0].startswith('/tmp:'))


if __name__ == '__main__':
    unittest.main()
