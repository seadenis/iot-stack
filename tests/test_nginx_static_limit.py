"""The first visit to the dashboard loads about a hundred static files at once: they need their own limit."""
from pathlib import Path
import re
import unittest

CONF = (Path(__file__).resolve().parents[1] / 'nginx/conf.d/grafana.conf').read_text(encoding='utf-8')


def location(name):
    found = re.findall(r'^    location ' + re.escape(name) + r' \{\n(.*?)^    \}', CONF, re.M | re.S)
    assert len(found) == 1, (name, len(found))
    return found[0]


class StaticLimit(unittest.TestCase):
    def test_static_files_have_a_separate_limit_with_room_for_the_first_visit(self):
        block = location('^~ /public/')
        zone, burst = re.search(r'limit_req zone=(\w+) burst=(\d+) nodelay;', block).groups()
        self.assertEqual(zone, 'dansu_static_per_ip')
        self.assertGreaterEqual(int(burst), 200)
        self.assertGreaterEqual(int(re.search(r'limit_conn dansu_edge_connections (\d+);', block).group(1)), 64)
        self.assertRegex(CONF, r'limit_req_zone \$dansu_edge_client_key\s+zone=dansu_static_per_ip:10m\s+rate=30r/s;')

    def test_static_files_are_proxied_like_the_rest(self):
        proxy = [x.split() for x in location('/').splitlines() if 'proxy_' in x]
        self.assertEqual(proxy, [x.split() for x in location('^~ /public/').splitlines() if 'proxy_' in x])

    def test_other_limits_did_not_change(self):
        server = CONF[CONF.rindex('listen 443 ssl;'):]
        self.assertIn('    limit_req zone=dansu_edge_per_ip burst=60 nodelay;\n', server)
        self.assertIn('    limit_conn dansu_edge_connections 20;\n', server)
        self.assertRegex(CONF, r'zone=dansu_edge_per_ip:10m\s+rate=2r/s;')
        self.assertIn('limit_req zone=dansu_public_per_ip burst=48 nodelay;', CONF)
        self.assertNotIn('limit_req', location('/'))


if __name__ == '__main__':
    unittest.main()
