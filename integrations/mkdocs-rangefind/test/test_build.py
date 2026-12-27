"""Unit and end-to-end tests for the mkdocs-rangefind plugin."""

import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
PKG_ROOT = os.path.abspath(os.path.join(HERE, ".."))
SRC_DIR = os.path.join(PKG_ROOT, "src")
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

import mkdocs_rangefind
from mkdocs_rangefind.plugin import (
    RangefindPlugin,
    _attr,
    _compute_build_hash,
    _find_rangefind_build,
    _inject_body_end,
    _inject_head,
    _resolve_assets_with_node,
    _should_skip_html,
)

FIXTURE = os.path.join(HERE, "fixture")
REPO_ROOT = os.path.abspath(os.path.join(HERE, "..", "..", ".."))
SITE_DIR = os.path.join(FIXTURE, "site")


def _link(target, link_path):
    if os.path.islink(link_path) or os.path.exists(link_path):
        if os.path.islink(link_path):
            os.unlink(link_path)
        elif os.path.isdir(link_path):
            shutil.rmtree(link_path)
        else:
            os.remove(link_path)
    os.symlink(target, link_path)


class RangefindMkDocsUnitTest(unittest.TestCase):
    def test_version_matches_pyproject(self):
        with open(os.path.join(PKG_ROOT, "pyproject.toml"), encoding="utf-8") as fh:
            match = re.search(r'^version\s*=\s*"([^"]+)"', fh.read(), re.MULTILINE)
        self.assertIsNotNone(match)
        self.assertEqual(mkdocs_rangefind.__version__, match.group(1))

    def test_attr_escapes_all_html_chars(self):
        self.assertEqual(_attr("""a&b"c'd<e>f"""), "a&amp;b&quot;c&#39;d&lt;e&gt;f")

    def test_render_element_preserves_false_booleans(self):
        plugin = RangefindPlugin()
        plugin.config = {
            "placeholder": "Find",
            "element_attributes": {"highlight": False, "hotkey": True, "empty": None},
        }
        el = plugin._render_element("/rangefind/")
        self.assertIn('highlight="false"', el)
        self.assertIn(" hotkey", el)
        self.assertNotIn("empty=", el)

    def test_safe_html_injection_skips_comments_script_and_pre(self):
        html = (
            "<html><head><title>x</title>"
            "<script>const s = '</head></body>';</script>"
            "</head><body>"
            "<!-- </body> -->"
            "<pre><code></body></code></pre>"
            "</body></html>"
        )
        with_head = _inject_head(html, '<link rel="stylesheet" href="rf.css">')
        self.assertLess(with_head.index('href="rf.css"'), with_head.rindex("</head>"))
        self.assertGreater(with_head.index('href="rf.css"'), with_head.index("</script>"))

        with_body = _inject_body_end(html, "<rangefind-search></rangefind-search>")
        self.assertTrue(with_body.endswith("<rangefind-search></rangefind-search>\n</body></html>"))

        plugin = RangefindPlugin()
        plugin.config = {"selector": '<div id="s">', "element_attributes": {}, "placeholder": "Search"}
        sel_html = '<html><body><pre><div id="s"></pre><div id="s"></div></body></html>'
        injected = plugin._inject_element(sel_html, "<rangefind-search></rangefind-search>")
        self.assertIn('<pre><div id="s"></pre>', injected)
        self.assertIn('<div id="s">\n<rangefind-search></rangefind-search></div>', injected)

    def test_resolve_assets_single_call_and_skip_css_when_theme_false(self):
        no_css = _resolve_assets_with_node(node_bin="node", project_dir=REPO_ROOT, include_css=False)
        self.assertTrue(os.path.isfile(no_css["js"]))
        self.assertIsNone(no_css["css"])
        self.assertTrue(os.path.isfile(no_css["wasm"]))

        with_css = _resolve_assets_with_node(node_bin="node", project_dir=REPO_ROOT, include_css=True)
        self.assertTrue(os.path.isfile(with_css["css"]))

    def test_should_skip_html_and_build_hash(self):
        self.assertTrue(_should_skip_html("404.html", ""))
        self.assertTrue(_should_skip_html("old/index.html", '<meta http-equiv="refresh" content="0;url=/new/">'))
        self.assertTrue(_should_skip_html("skip/index.html", "<body data-rangefind-ignore></body>"))
        self.assertFalse(_should_skip_html("guide/index.html", "<main>OK</main>"))

        with tempfile.TemporaryDirectory() as tmp:
            idx = os.path.join(tmp, "index.html")
            with open(idx, "w", encoding="utf-8") as fh:
                fh.write("<h1>v1</h1>")
            h1 = _compute_build_hash(tmp, [], "/")
            with open(idx, "w", encoding="utf-8") as fh:
                fh.write("<h1>v2</h1>")
            h2 = _compute_build_hash(tmp, [], "/")
            self.assertNotEqual(h1, h2)


@unittest.skipUnless(_find_rangefind_build(start_dir=REPO_ROOT), "rangefind-build binary not installed")
class RangefindMkDocsBuildTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        node_modules = os.path.join(FIXTURE, "node_modules")
        os.makedirs(node_modules, exist_ok=True)
        _link(REPO_ROOT, os.path.join(node_modules, "rangefind"))

        if os.path.isdir(SITE_DIR):
            shutil.rmtree(SITE_DIR)

        result = subprocess.run(
            [sys.executable, "-m", "mkdocs", "build", "--strict"],
            cwd=FIXTURE,
            capture_output=True,
            text=True,
            timeout=120,
        )
        cls.build = result
        if result.returncode != 0:
            raise AssertionError(
                "mkdocs build failed:\n"
                f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
            )

    def test_build_succeeded(self):
        self.assertEqual(self.build.returncode, 0, self.build.stderr)

    def test_manifest_exists_and_indexed_all_pages(self):
        manifest_path = os.path.join(SITE_DIR, "rangefind", "manifest.min.json")
        self.assertTrue(os.path.isfile(manifest_path), manifest_path)
        with open(manifest_path, encoding="utf-8") as handle:
            manifest = json.load(handle)
        self.assertGreaterEqual(
            manifest.get("total", 0), 2, f"expected >=2 docs, manifest={manifest!r}"
        )

    def test_widget_assets_copied(self):
        assets = os.path.join(SITE_DIR, "_rangefind")
        self.assertTrue(os.path.isfile(os.path.join(assets, "rangefind-search.js")))
        self.assertTrue(os.path.isfile(os.path.join(assets, "rangefind-search.css")))
        self.assertTrue(os.path.isfile(os.path.join(assets, "rangefind_wasm.wasm")))

    def test_page_html_has_injected_tags(self):
        index_html = os.path.join(SITE_DIR, "index.html")
        with open(index_html, encoding="utf-8") as handle:
            html = handle.read()
        self.assertIn('<script type="module"', html)
        self.assertIn("rangefind-search.js", html)
        self.assertIn("<rangefind-search", html)
        self.assertIn("rangefind-search.css", html)

    def test_nested_relative_paths(self):
        about_html = os.path.join(SITE_DIR, "about", "index.html")
        with open(about_html, encoding="utf-8") as handle:
            html = handle.read()
        self.assertIn("../_rangefind/rangefind-search.js", html)
        self.assertIn('src="../rangefind/"', html)

    def test_index_is_searchable(self):
        script = os.path.join(HERE, "verify_search.mjs")
        result = subprocess.run(
            ["node", script, SITE_DIR, "rangefind", "xylophone"],
            capture_output=True,
            text=True,
            timeout=120,
        )
        self.assertEqual(
            result.returncode,
            0,
            f"search verification failed:\nstdout:\n{result.stdout}\n"
            f"stderr:\n{result.stderr}",
        )
        self.assertIn("resolved to the About page", result.stdout)


if __name__ == "__main__":
    unittest.main(verbosity=2)
