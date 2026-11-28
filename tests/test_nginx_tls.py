"""TLS policy for the public nginx vhosts: TLS 1.2+ only, AEAD-only TLS 1.2 suites."""
from pathlib import Path
import re
import unittest

CONF = Path(__file__).resolve().parents[1] / 'nginx' / 'conf.d' / 'grafana.conf'


def directive(name):
    text = CONF.read_text(encoding='utf-8')
    found = re.findall(rf'^\s*{name}\s+([^;]+);', text, re.M)
    return found


class NginxTlsPolicy(unittest.TestCase):
    def test_protocols(self):
        self.assertEqual(directive('ssl_protocols'), ['TLSv1.2 TLSv1.3'])

    def test_tls12_suites_are_aead_only(self):
        ciphers = directive('ssl_ciphers')
        self.assertEqual(len(ciphers), 1, 'exactly one http-level ssl_ciphers')
        suites = ciphers[0].strip().split(':')
        self.assertTrue(suites)
        for suite in suites:
            with self.subTest(suite=suite):
                self.assertTrue(suite.startswith('ECDHE-'), 'forward secrecy required')
                self.assertRegex(suite, r'(GCM-SHA(256|384)|CHACHA20-POLY1305)$', 'AEAD only, no CBC')
        self.assertTrue(any('ECDSA' in s for s in suites), 'certificate is ECDSA')

    def test_server_order(self):
        self.assertEqual(directive('ssl_prefer_server_ciphers'), ['on'])


if __name__ == '__main__':
    unittest.main()
