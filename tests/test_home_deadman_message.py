"""home_deadman speaks Russian like the other home alerts (home_power, isp_mmt)."""
from pathlib import Path
import re
import unittest

TICK = Path(__file__).resolve().parents[1] / 'kapacitor' / 'tasks' / 'home_deadman.tick'


class HomeDeadmanMessage(unittest.TestCase):
    def setUp(self):
        m = re.search(r"\.message\('(.*)'\)", TICK.read_text())
        self.assertIsNotNone(m)
        self.msg = m.group(1)

    def test_russian_ok_and_critical(self):
        self.assertRegex(self.msg, r'^\{\{ if eq \.Level "OK" \}\}OK — .+\{\{ else \}\}CRITICAL — .+\{\{ end \}\}$')
        self.assertIn('больше 10 минут', self.msg)
        self.assertRegex(self.msg, r'[а-я]')

    def test_old_english_text_gone(self):
        for word in ('RESTORED', 'NO_DATA', 'DANSU HOME probe'):
            self.assertNotIn(word, self.msg)

    def test_details_and_routes_unchanged(self):
        t = TICK.read_text()
        for s in (".details('{{ .Message }}<br>", ".id('dansu_home_deadman')", ".stateChangesOnly()",
                  ".mqtt('dansu/alerts/monitoring/home_deadman')", '.email()'):
            self.assertIn(s, t)


if __name__ == '__main__':
    unittest.main()
