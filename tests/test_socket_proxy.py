"""T10: Telegraf reads the Docker API only through a read-only socket proxy (F6)."""
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[1]
COMPOSE = ROOT / 'docker-compose.yml'
TELEGRAF_CONF = ROOT / 'telegraf' / 'telegraf.conf'
PROXY_SOCKET_DIR = '/var/run/socket-proxy'
PROXY_GID = '2375'
PROXY_IMAGE = re.compile(r'^wollomatic/socket-proxy:1\.\d+\.\d+@sha256:[0-9a-f]{64}$')


def service_block(name):
    """Lines of one top-level service in docker-compose.yml (stdlib only, no YAML parser)."""
    lines = COMPOSE.read_text(encoding='utf-8').splitlines()
    start = None
    for i, line in enumerate(lines):
        if line == f'  {name}:':
            start = i + 1
            break
    if start is None:
        return None
    block = []
    for line in lines[start:]:
        if line and not line.startswith('   ') and not line.startswith('#') and line.strip():
            break
        block.append(line)
    return '\n'.join(block)


def scalar(block, key):
    m = re.search(rf'^\s{{4}}{key}:\s*(.+?)\s*$', block, re.M)
    return m.group(1).strip('"\'') if m else None


def list_items(block, key):
    """Items of a block-style list `key:` at service level (4-space indent)."""
    m = re.search(rf'^\s{{4}}{key}:\s*\n((?:\s{{6}}-.*\n?|\s*#.*\n?)+)', block, re.M)
    if not m:
        inline = re.search(rf'^\s{{4}}{key}:\s*\[(.*)\]\s*$', block, re.M)
        if inline:
            return [x.strip().strip('"\'') for x in inline.group(1).split(',') if x.strip()]
        return []
    items = []
    for line in m.group(1).splitlines():
        s = line.strip()
        if s.startswith('-'):
            items.append(s[1:].strip().strip('"\''))
    return items


def proxy_flags():
    block = service_block('socket-proxy')
    return list_items(block, 'command')


def allow_regex(method):
    for flag in proxy_flags():
        if flag.startswith(f'-allow{method}='):
            # socket-proxy anchors the expression itself (^...$)
            return re.compile('^' + flag.split('=', 1)[1] + '$')
    return None


# Requests Telegraf's docker input and the Docker Go client make (API version negotiated).
NEEDED_GET = [
    '/_ping',
    '/v1.47/_ping',
    '/v1.47/version',
    '/v1.47/info',
    '/v1.47/containers/json',
    '/v1.47/containers/json?all=1&filters=%7B%7D',
    '/v1.47/containers/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef/json',
    '/v1.47/containers/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef/stats?stream=false',
]
FORBIDDEN_GET = [
    '/v1.47/containers/abc/export',
    '/v1.47/containers/abc/archive?path=/',
    '/v1.47/containers/abc/logs',
    '/v1.47/containers/abc/attach/ws',
    '/v1.47/images/json',
    '/v1.47/secrets',
    '/v1.47/volumes',
    '/v1.47/events',
    '/v1.47/exec/abc/json',
    '/v1.47/containers/json/../../images/json',
]


def path_only(url):
    return url.split('?', 1)[0]


class SocketProxyService(unittest.TestCase):
    def setUp(self):
        self.block = service_block('socket-proxy')
        self.assertIsNotNone(self.block, 'service socket-proxy must exist')

    def test_image_pinned_by_digest(self):
        self.assertRegex(scalar(self.block, 'image') or '', PROXY_IMAGE)

    def test_container_name_and_restart(self):
        self.assertEqual(scalar(self.block, 'container_name'), 'socket-proxy')
        self.assertEqual(scalar(self.block, 'restart'), 'unless-stopped')

    def test_hardening(self):
        self.assertEqual(scalar(self.block, 'read_only'), 'true')
        self.assertEqual(list_items(self.block, 'cap_drop'), ['ALL'])
        self.assertNotIn('cap_add', self.block)
        self.assertIn('no-new-privileges:true', list_items(self.block, 'security_opt'))
        self.assertEqual(scalar(self.block, 'network_mode'), 'none')
        self.assertIsNotNone(scalar(self.block, 'mem_limit'))
        self.assertNotIn('ports:', self.block)
        self.assertNotIn('privileged', self.block)

    def test_docker_socket_read_only_and_shared_dir(self):
        vols = list_items(self.block, 'volumes')
        self.assertIn('/var/run/docker.sock:/var/run/docker.sock:ro', vols)
        self.assertIn(f'socket-proxy:{PROXY_SOCKET_DIR}', vols)

    def test_listens_on_unix_socket_only(self):
        flags = proxy_flags()
        self.assertIn(f'-proxysocketendpoint={PROXY_SOCKET_DIR}/docker.sock', flags)
        self.assertIn('-proxysocketendpointfilemode=0660', flags)
        self.assertFalse(any(f.startswith('-listenip') for f in flags))

    def test_user_root_owner_with_proxy_group(self):
        # uid 0 (no capabilities) owns docker.sock and the root-owned named volume;
        # the socket gets the proxy group so only telegraf (group_add) can connect.
        self.assertEqual(scalar(self.block, 'user'), f'0:{PROXY_GID}')

    def test_only_get_and_head(self):
        methods = {f.split('=', 1)[0][len('-allow'):] for f in proxy_flags()
                   if f.startswith('-allow') and '=' in f and f.split('=', 1)[0][len('-allow'):].isupper()}
        self.assertEqual(methods, {'GET', 'HEAD'})

    def test_allowlist_covers_telegraf(self):
        rx = allow_regex('GET')
        self.assertIsNotNone(rx)
        for url in NEEDED_GET:
            with self.subTest(url=url):
                self.assertRegex(path_only(url), rx)
        head = allow_regex('HEAD')
        self.assertIsNotNone(head)
        self.assertRegex('/_ping', head)

    def test_allowlist_rejects_everything_else(self):
        rx = allow_regex('GET')
        for url in FORBIDDEN_GET:
            with self.subTest(url=url):
                self.assertNotRegex(path_only(url), rx)

    def test_healthcheck(self):
        self.assertIn('-allowhealthcheck', proxy_flags())
        self.assertIn('healthcheck:', self.block)


class TelegrafUsesProxy(unittest.TestCase):
    def setUp(self):
        self.block = service_block('telegraf')

    def test_no_raw_docker_socket(self):
        self.assertNotIn('/var/run/docker.sock', self.block)
        self.assertNotIn('DOCKER_SOCK_GID', self.block)
        # Only the proxy socket group, not the host docker group.
        self.assertEqual(list_items(self.block, 'group_add'), [PROXY_GID])

    def test_mounts_proxy_dir_read_only(self):
        self.assertIn(f'socket-proxy:{PROXY_SOCKET_DIR}:ro', list_items(self.block, 'volumes'))

    def test_depends_on_proxy(self):
        self.assertRegex(self.block, r'socket-proxy:\s*\{\s*condition:\s*service_healthy\s*\}')

    def test_endpoint(self):
        text = TELEGRAF_CONF.read_text(encoding='utf-8')
        self.assertEqual(re.findall(r'^\s*endpoint\s*=\s*"([^"]+)"', text, re.M),
                         [f'unix://{PROXY_SOCKET_DIR}/docker.sock'])

    def test_no_other_service_mounts_docker_socket(self):
        text = COMPOSE.read_text(encoding='utf-8')
        mounts = re.findall(r'^\s*-\s*/var/run/docker\.sock:.*$', text, re.M)
        self.assertEqual([m.strip() for m in mounts], ['- /var/run/docker.sock:/var/run/docker.sock:ro'])

    def test_named_volume_declared(self):
        text = COMPOSE.read_text(encoding='utf-8')
        top = text.split('\nvolumes:\n', 1)[1].split('\nsecrets:\n', 1)[0]
        self.assertRegex(top, re.compile(r'^ {2}socket-proxy:\s*$', re.M))


if __name__ == '__main__':
    unittest.main()
