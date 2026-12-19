import py_compile
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parent.parent


class SmokeTests(unittest.TestCase):
    def test_python_files_compile(self):
        py_compile.compile(str(ROOT / "relay.py"), doraise=True)
        py_compile.compile(str(ROOT / "tools" / "risk_flags.py"), doraise=True)

    def test_dashboard_html_exists(self):
        html = (ROOT / "index.html").read_text(encoding="utf-8")
        self.assertIn("<html", html.lower())
        self.assertNotIn("Bearer ", html)


if __name__ == "__main__":
    unittest.main()
