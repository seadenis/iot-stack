"""The first visit to the dashboard loads about a hundred static files at once: they need their own limit."""
from pathlib import Path
import re
import unittest

CONF = (Path(__file__).resolve().parents[1] / 'nginx/conf.d/grafana.conf').read_text(encoding='utf-8')
SITE = CONF[CONF.rindex('listen 443 ssl;'):]


def location(name):
    found = re.findall(r'^    location ' + re.escape(name) + r' \{\n(.*?)^    \}', SITE, re.M | re.S)
    assert len(found) == 1, (name, len(found))
    return found[0]


class StaticLimit(unittest.TestCase):
    def test_static_files_have_a_separate_limit_with_room_for_the_first_visit(self):
        block = location('^~ /public/')
        zone, burst = re.search(r'limit_req zone=(\w+) burst=(\d+) nodelay;', block).groups()
        self.assertEqual(zone, 'dansu_static_per_ip')
        self.assertGreaterEqual(int(burst), 200)
        self.assertRegex(CONF, r'limit_req_zone \$dansu_edge_client_key\s+zone=dansu_static_per_ip:10m\s+rate=30r/s;')

    def test_connections_are_counted_separately(self):
        # In HTTP/2 every request counts as a connection: with one counter the files use up the limit of the panels.
        for name, zone, least in (('^~ /public/', 'dansu_static_connections', 100),
                                  ('~ ^/api/public/dashboards/[^/]+/panels/[0-9]+/query$', 'dansu_query_connections', 40)):
            found = re.findall(r'limit_conn (\w+) (\d+);', location(name))
            self.assertEqual([x[0] for x in found], [zone])
            self.assertTrue(least <= int(found[0][1]) <= 128, found)
            self.assertRegex(CONF, r'limit_conn_zone \$dansu_edge_client_key\s+zone=%s:10m;' % zone)

    def test_static_files_are_proxied_like_the_rest(self):
        proxy = [x.split() for x in location('/').splitlines() if 'proxy_' in x]
        self.assertEqual(proxy, [x.split() for x in location('^~ /public/').splitlines() if 'proxy_' in x])

    def test_other_limits_did_not_change(self):
        self.assertIn('    limit_req zone=dansu_edge_per_ip burst=60 nodelay;\n', SITE)
        self.assertIn('    limit_conn dansu_edge_connections 20;\n', SITE)
        self.assertRegex(CONF, r'zone=dansu_edge_per_ip:10m\s+rate=2r/s;')
        self.assertIn('limit_req zone=dansu_public_per_ip burst=48 nodelay;', CONF)
        self.assertNotIn('limit_req', location('/'))


if __name__ == '__main__':
    unittest.main()
