"""T18: fewer false alarms from home-side network blips.

Connection failures of the ops probes alert only when no successful probe was seen for 15 minutes
(max/min over a 15m window); real policy violations (legacy TLS negotiated, wrong HTTP code with a
working connection, missing HSTS/CSP, certificate close to expiry) stay immediate (last value).
home_deadman waits 10 minutes. MMT down alone is a WARNING; CRITICAL only when MMT and the
neighbour MTS line are both down.
"""
from pathlib import Path
import re
import unittest

TASKS = Path(__file__).resolve().parents[1] / 'kapacitor' / 'tasks'


def tick(name):
    return (TASKS / f'{name}.tick').read_text(encoding='utf-8')


def norm(s):
    return re.sub(r'\s+', ' ', s).strip()


def lambda_of(text, kind, start=0):
    """Body of the first .warn(lambda: ...) / .crit(lambda: ...) after `start`, whitespace-normalised."""
    i = text.index(f'.{kind}(lambda:', start) + len(f'.{kind}(lambda:')
    depth = 1
    j = i
    while depth:
        c = text[j]
        depth += c == '('
        depth -= c == ')'
        j += 1
    return norm(text[i:j - 1])


def alert_blocks(text):
    """Split a tick into chunks, each starting at an alert()/deadman() node."""
    idx = [m.start() for m in re.finditer(r'\|(alert|deadman)\(', text)]
    return [text[a:b] for a, b in zip(idx, idx[1:] + [len(text)])]


def queries(text):
    return [norm(q) for q in re.findall(r"query\('''(.*?)'''\)", text, re.S)]


def periods(text):
    return re.findall(r'\.period\((\w+)\)', text)


class TlsSecurity(unittest.TestCase):
    def setUp(self):
        self.t = tick('tls_security')
        self.q = queries(self.t)[0]

    def test_window_15m(self):
        self.assertEqual(periods(self.t), ['15m'])

    def test_max_fields(self):
        for f in ('tls10_tested', 'tls11_tested', 'tls12_ok', 'tls13_ok'):
            self.assertIn(f'max("{f}") AS "{f}_max"', self.q)
        for f in ('tls10_negotiated', 'tls11_negotiated'):
            self.assertIn(f'last("{f}") AS "{f}"', self.q)

    def test_warn_only_when_no_successful_test_in_window(self):
        self.assertEqual(lambda_of(self.t, 'warn'), '"tls10_tested_max" != 1 OR "tls11_tested_max" != 1')

    def test_crit_negotiated_immediate_modern_tls_windowed(self):
        self.assertEqual(lambda_of(self.t, 'crit'),
                         '"tls10_negotiated" != 0 OR "tls11_negotiated" != 0 '
                         'OR "tls12_ok_max" != 1 OR "tls13_ok_max" != 1')

    def test_route_unchanged(self):
        for s in (".id('dansu_tls_security')", ".stateChangesOnly()", ".mqtt('dansu/alerts/monitoring/tls_security')"):
            self.assertIn(s, self.t)


class Certificate(unittest.TestCase):
    def setUp(self):
        self.t = tick('certificate')
        self.q = queries(self.t)[0]

    def test_window_and_fields(self):
        self.assertEqual(periods(self.t), ['15m'])
        self.assertIn('max("verify_ok") AS "verify_ok_max"', self.q)
        self.assertIn('max("parse_ok") AS "parse_ok_max"', self.q)
        self.assertIn('last("days_remaining") AS "days_remaining"', self.q)

    def test_crit(self):
        self.assertEqual(lambda_of(self.t, 'crit'),
                         '"verify_ok_max" != 1 OR "parse_ok_max" != 1 OR ("parse_ok" == 1 AND "days_remaining" < 7)')

    def test_warn_unchanged(self):
        self.assertEqual(lambda_of(self.t, 'warn'),
                         '"verify_ok" == 1 AND "parse_ok" == 1 AND "days_remaining" < 21 AND "days_remaining" >= 7')


class HttpsHealth(unittest.TestCase):
    def setUp(self):
        self.t = tick('https_health')
        self.q = queries(self.t)[0]

    def test_window_and_fields(self):
        self.assertEqual(periods(self.t), ['15m'])
        self.assertIn('max("ok") AS "ok_max"', self.q)
        self.assertIn('mean("total_ms") AS "avg_total_ms_15m"', self.q)
        self.assertNotIn('avg_total_ms_3m', self.t)

    def test_crit(self):
        self.assertEqual(lambda_of(self.t, 'crit'),
                         '"ok_max" != 1 OR ("curl_rc" == 0 AND ("final_http_code" < 200 OR "final_http_code" >= 300)) '
                         'OR "avg_total_ms_15m" > 1500.0')

    def test_warn(self):
        self.assertEqual(lambda_of(self.t, 'warn'),
                         '"ok" == 1 AND "curl_rc" == 0 AND "final_http_code" >= 200 AND "final_http_code" < 300 '
                         'AND "avg_total_ms_15m" > 500.0 AND "avg_total_ms_15m" <= 1500.0')

    def test_message_mentions_15_minutes(self):
        msg = re.search(r"\.message\('(.*)'\)", self.t)[1]
        self.assertIn('15 минут', msg)
        self.assertIn('avg_total_ms_15m', msg)


class SiteSecurity(unittest.TestCase):
    def setUp(self):
        self.t = tick('site_security')
        self.dns, self.headers = alert_blocks(self.t)
        self.qd, self.qh = queries(self.t)

    def test_windows(self):
        self.assertEqual(periods(self.t), ['15m', '15m'])

    def test_dns(self):
        self.assertIn('max("a_ok") AS "a_ok_max"', self.qd)
        self.assertIn('min("aaaa_rc") AS "aaaa_rc_min"', self.qd)
        self.assertEqual(lambda_of(self.dns, 'crit'), '"a_ok_max" != 1')
        self.assertEqual(lambda_of(self.dns, 'warn'),
                         '"a_ok" == 1 AND "a_count" >= 1 AND "a_rc" == 0 AND "aaaa_rc_min" != 0')

    def test_headers(self):
        self.assertIn('min("curl_rc") AS "curl_rc_min"', self.qh)
        self.assertEqual(lambda_of(self.headers, 'crit'),
                         '"curl_rc_min" != 0 OR ("curl_rc" == 0 AND ("hsts" != 1 OR "csp" != 1))')
        self.assertIn('"curl_rc" == 0 AND "hsts" == 1 AND "csp" == 1', lambda_of(self.headers, 'warn'))

    def test_ids_unchanged(self):
        for s in (".id('dansu_dns_health')", ".id('dansu_security_headers')",
                  ".mqtt('dansu/alerts/monitoring/dns_health')", ".mqtt('dansu/alerts/monitoring/security_headers')"):
            self.assertIn(s, self.t)


class HomeDeadman(unittest.TestCase):
    def test_10_minutes(self):
        t = tick('home_deadman')
        self.assertEqual(periods(t), ['10m'])
        self.assertIn('|deadman(0.0, 1m)', t)
        self.assertIn('больше 10 минут', t)
        self.assertNotIn('3 минут', t)


class IspMmt(unittest.TestCase):
    def setUp(self):
        self.t = tick('isp_mmt')
        self.blocks = alert_blocks(self.t)

    def test_two_queries_10m_aligned(self):
        qs = queries(self.t)
        self.assertEqual(len(qs), 2)
        self.assertIn("\"channel\" = 'pi/RTT_Home'", qs[0])
        self.assertIn("\"channel\" = 'pi/RTT_Home_MTS'", qs[1])
        self.assertEqual(periods(self.t), ['10m', '10m'])
        self.assertEqual(self.t.count('.align()'), 2)

    def test_mmt_alone_is_warning(self):
        mmt = self.blocks[0]
        self.assertIn(".id('dansu_isp_mmt')", mmt)
        self.assertEqual(lambda_of(mmt, 'warn'), '"min_rtt" >= 10000.0 AND "n" >= 2')
        self.assertNotIn('.crit(', mmt)
        self.assertIn(".mqtt('dansu/alerts/monitoring/isp_mmt')", mmt)
        self.assertIn('WARNING —', mmt)
        self.assertIn('10 минут', mmt)
        self.assertIn('.email()', mmt)

    def test_both_down_is_critical(self):
        self.assertRegex(norm(self.t), r"\|join\(\w+\) \.as\('mmt', 'mts'\) \.tolerance\(\w+\)")
        both = self.blocks[1]
        self.assertIn(".id('dansu_isp_home_all_down')", both)
        self.assertEqual(lambda_of(both, 'crit'),
                         '"mmt.min_rtt" >= 10000.0 AND "mmt.n" >= 2 AND "mts.max_rtt" < 0.0 AND "mts.n" >= 3')
        self.assertNotIn('.warn(', both)
        self.assertIn(".mqtt('dansu/alerts/monitoring/isp_home_all_down')", both)
        self.assertIn('CRITICAL —', both)
        self.assertIn('.email()', both)
        self.assertIn('.stateChangesOnly()', both)

    def test_details_on_both(self):
        for b in self.blocks:
            self.assertIn(".details('{{ .Message }}<br>", b)


if __name__ == '__main__':
    unittest.main()
