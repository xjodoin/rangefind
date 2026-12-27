"""Rangefind MkDocs plugin.

After MkDocs finishes building the site, this plugin builds the static search
index with the native ``rangefind-build html`` binary (falling back to a built-in
HTML crawler + ``rangefind-build --input docs.jsonl`` when the ``html``
subcommand is unavailable or ``enrich`` is configured), skips rebuilds when the
HTML content hash is unchanged, resolves and copies the widget JS/CSS and
WebAssembly runtime files in a single Node call, and safely injects the widget
tags into every rendered page without mutating ``<script>``, ``<style>``,
``<textarea>``, ``<pre>``, or HTML comments.
"""

from __future__ import annotations

import hashlib
import html as html_lib
import json
import os
import posixpath
import re
import shutil
import subprocess
import tempfile
from html.parser import HTMLParser
from urllib.parse import urlsplit

from mkdocs.config import config_options
from mkdocs.exceptions import PluginError
from mkdocs.plugins import BasePlugin
from mkdocs.utils import get_relative_url

try:  # MkDocs >= 1.2 ships a namespaced logger helper.
    from mkdocs.plugins import get_plugin_logger

    log = get_plugin_logger(__name__)
except ImportError:  # pragma: no cover - very old MkDocs
    import logging

    log = logging.getLogger(f"mkdocs.plugins.{__name__}")

HASH_FILE = ".rangefind-build-hash"
_BIN_NAME = "rangefind-build.exe" if os.name == "nt" else "rangefind-build"
_RAW_CONTAINERS = frozenset(("script", "style", "textarea", "pre"))
_SKIP_TEXT_TAGS = frozenset(("script", "style", "noscript", "template", "svg", "math", "iframe", "canvas", "nav", "aside"))
_REDIRECT_RE = re.compile(r"""<meta\b[^>]*http-equiv\s*=\s*["']?refresh["']?[^>]*>""", re.IGNORECASE)
_PAGE_IGNORE_RE = re.compile(r"""<(?:html|body)\b[^>]*\bdata-rangefind-ignore\b""", re.IGNORECASE)


class RangefindPlugin(BasePlugin):
    """Build a Rangefind index after the site is built and inject the widget."""

    config_scheme = (
        ("enabled", config_options.Type(bool, default=True)),
        ("base_url", config_options.Type(str, default="")),
        ("output_dir", config_options.Type(str, default="rangefind")),
        ("assets_dir", config_options.Type(str, default="_rangefind")),
        ("theme", config_options.Type(bool, default=False)),
        ("node_command", config_options.Type(str, default="node")),
        ("builder_path", config_options.Type(str, default="")),
        ("incremental", config_options.Type(bool, default=True)),
        ("enrich", config_options.Type(str, default="")),
        ("placement", config_options.Choice(("body_end", "manual"), default="body_end")),
        ("selector", config_options.Type(str, default="")),
        ("placeholder", config_options.Type(str, default="Search")),
        ("element_attributes", config_options.Type(dict, default={})),
        ("element_js_path", config_options.Type(str, default="")),
        ("element_css_path", config_options.Type(str, default="")),
        ("element_wasm_path", config_options.Type(str, default="")),
        ("element_core_wasm_path", config_options.Type(str, default="")),
    )

    # ---- lifecycle hooks -------------------------------------------------

    def on_post_build(self, config, **kwargs):
        """Crawl the built site with rangefind-build and stage JS/CSS/WASM assets."""
        if not self.config["enabled"]:
            return

        site_dir = config["site_dir"]
        project_dir = _project_dir(config)
        output_abs = os.path.join(site_dir, self.config["output_dir"].strip("/"))
        assets_abs = os.path.join(site_dir, self.config["assets_dir"].strip("/"))
        base_url = self._resolve_base_url(config)
        enrich_cfg = self.config["enrich"].strip()
        enrich_abs = os.path.join(project_dir, enrich_cfg) if enrich_cfg else ""

        # 1. Build the index with content-hash incremental skipping + atomic swap.
        result = _build_index_from_html(
            site_dir=site_dir,
            output_abs=output_abs,
            base_url=base_url,
            exclude_dirs=[output_abs, assets_abs],
            builder_path=self.config["builder_path"].strip() or None,
            incremental=bool(self.config["incremental"]),
            enrich_path=enrich_abs or None,
            node_bin=_node_binary(self.config["node_command"]),
            start_dir=project_dir,
        )
        if result["skipped"]:
            log.info("Rangefind index unchanged (hash %s); skipping rebuild.", result["hash"][:8])
        else:
            log.info("Built Rangefind index (%d doc(s)) -> %s", result["docs"], output_abs)

        # 2. Resolve and copy JS, optional CSS, WASM, and optional core WASM.
        assets = self._resolve_assets(project_dir)
        os.makedirs(assets_abs, exist_ok=True)
        shutil.copyfile(assets["js"], os.path.join(assets_abs, "rangefind-search.js"))
        if self.config["theme"] and assets.get("css"):
            shutil.copyfile(assets["css"], os.path.join(assets_abs, "rangefind-search.css"))
        if assets.get("wasm"):
            shutil.copyfile(assets["wasm"], os.path.join(assets_abs, "rangefind_wasm.wasm"))
        if assets.get("core_wasm"):
            shutil.copyfile(assets["core_wasm"], os.path.join(assets_abs, "rangefind_core.wasm"))
        log.info("Copied Rangefind widget assets to %s", assets_abs)

    def on_post_page(self, output, page, config, **kwargs):
        """Inject the widget tags safely into rendered HTML pages."""
        if not self.config["enabled"]:
            return output

        assets_dir = self.config["assets_dir"].strip("/")
        output_dir = self.config["output_dir"].strip("/")
        page_url = page.url

        js_href = get_relative_url(f"{assets_dir}/rangefind-search.js", page_url)
        index_src = get_relative_url(f"{output_dir}/", page_url)

        head_parts = []
        if self.config["theme"]:
            css_href = get_relative_url(f"{assets_dir}/rangefind-search.css", page_url)
            if not _contains_safe_asset(output, css_href):
                head_parts.append(f'<link rel="stylesheet" href="{_attr(css_href)}">')
        if not _contains_safe_asset(output, js_href):
            head_parts.append(f'<script type="module" src="{_attr(js_href)}"></script>')
        if head_parts:
            output = _inject_head(output, "\n".join(head_parts))

        if self.config["placement"] != "manual":
            element = self._render_element(index_src)
            output = self._inject_element(output, element)

        return output

    # ---- helpers ---------------------------------------------------------

    def _resolve_base_url(self, config):
        configured = self.config["base_url"].strip()
        if configured:
            return configured
        site_url = config.get("site_url")
        if site_url:
            path = urlsplit(site_url).path or "/"
            return path if path.endswith("/") else path + "/"
        return "/"

    def _render_element(self, index_src):
        attrs = {"src": index_src, "placeholder": self.config["placeholder"]}
        for key, value in (self.config["element_attributes"] or {}).items():
            if value is True:
                attrs[str(key)] = ""  # bare boolean attribute
            elif value is False:
                attrs[str(key)] = "false"  # explicitly disable default-on booleans
            elif value is None:
                continue
            else:
                attrs[str(key)] = str(value)
        rendered = []
        for key, value in attrs.items():
            rendered.append(key if value == "" else f'{key}="{_attr(value)}"')
        return f"<rangefind-search {' '.join(rendered)}></rangefind-search>"

    def _inject_element(self, output, element):
        selector = self.config["selector"]
        if selector:
            idx = _find_safe_substring(output, selector)
            if idx != -1:
                cut = idx + len(selector)
                return output[:cut] + "\n" + element + output[cut:]
            log.warning(
                "mkdocs-rangefind: selector %r not found on a page; "
                "falling back to placement before </body>.",
                selector,
            )
        return _inject_body_end(output, element)

    def _resolve_assets(self, project_dir):
        """Resolve JS, optional CSS, WASM, and optional core WASM in ONE Node call."""
        include_css = bool(self.config["theme"])
        js_cfg = self.config["element_js_path"].strip()
        css_cfg = self.config["element_css_path"].strip()
        wasm_cfg = self.config["element_wasm_path"].strip()
        core_cfg = self.config["element_core_wasm_path"].strip()

        resolved = {
            "js": _require_file(js_cfg, project_dir) if js_cfg else None,
            "css": _require_file(css_cfg, project_dir) if (include_css and css_cfg) else None,
            "wasm": _require_file(wasm_cfg, project_dir) if wasm_cfg else None,
            "core_wasm": _require_file(core_cfg, project_dir) if core_cfg else None,
        }

        need_js = resolved["js"] is None
        need_css = include_css and resolved["css"] is None
        need_wasm = resolved["wasm"] is None
        need_core = resolved["core_wasm"] is None

        if need_js or need_css or need_wasm or need_core:
            node_bin = _node_binary(self.config["node_command"])
            node_assets = _resolve_assets_with_node(
                node_bin=node_bin,
                project_dir=project_dir,
                include_css=need_css,
            )
            if need_js:
                resolved["js"] = _require_file(node_assets["js"], project_dir)
            if need_css and node_assets.get("css"):
                resolved["css"] = _require_file(node_assets["css"], project_dir)
            if need_wasm and node_assets.get("wasm"):
                resolved["wasm"] = _require_file(node_assets["wasm"], project_dir)
            if need_core and node_assets.get("core_wasm"):
                candidate = node_assets["core_wasm"]
                if os.path.isfile(candidate):
                    resolved["core_wasm"] = candidate

        if not resolved["js"]:
            raise PluginError("mkdocs-rangefind: could not resolve rangefind-search.js.")
        if include_css and not resolved["css"]:
            raise PluginError("mkdocs-rangefind: theme=True but could not resolve rangefind-search.css.")
        return resolved


# ---- builder & crawler helpers -------------------------------------------


def _find_rangefind_build(builder_path=None, start_dir=None):
    candidates = []
    if builder_path:
        candidates.append(builder_path)
    env_bin = os.environ.get("RANGEFIND_BUILD_BIN", "").strip()
    if env_bin:
        candidates.append(env_bin)

    cur = os.path.abspath(start_dir or os.getcwd())
    while True:
        candidates.append(os.path.join(cur, "rust", "builder", "target", "release", _BIN_NAME))
        parent = os.path.dirname(cur)
        if parent == cur:
            break
        cur = parent
    which_bin = shutil.which(_BIN_NAME)
    if which_bin:
        candidates.append(which_bin)

    for candidate in candidates:
        if not candidate or not os.path.isfile(candidate):
            continue
        try:
            probe = subprocess.run([candidate, "--help"], capture_output=True, text=True, check=False)
        except OSError:
            continue
        help_text = f"{probe.stdout}\n{probe.stderr}"
        return {"bin": candidate, "supports_html": bool(re.search(r"\bhtml\b", help_text, re.IGNORECASE))}
    return None


def _is_redirect_stub(html_text):
    return bool(_REDIRECT_RE.search(html_text))


def _should_skip_html(rel_path, html_text=""):
    norm = rel_path.replace(os.sep, "/").lower()
    if norm == "404.html" or norm.endswith("/404.html"):
        return True
    if _PAGE_IGNORE_RE.search(html_text):
        return True
    if _is_redirect_stub(html_text):
        return True
    return False


class _DocExtractor(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.title_parts = []
        self.h1_parts = []
        self.body_parts = []
        self.description = ""
        self.lang = ""
        self._skip_depth = 0
        self._in_title = False
        self._in_h1 = False
        self._in_main = 0
        self._main_parts = []

    def handle_starttag(self, tag, attrs):
        tag = tag.lower()
        attr_map = {k.lower(): (v or "") for k, v in attrs}
        if tag == "html" and not self.lang and attr_map.get("lang"):
            self.lang = attr_map["lang"].strip().lower().split("-")[0].split("_")[0]
        if tag == "meta" and not self.description:
            if attr_map.get("name", "").lower() == "description" and attr_map.get("content"):
                self.description = attr_map["content"].strip()
        if tag in _SKIP_TEXT_TAGS or "data-rangefind-ignore" in attr_map:
            self._skip_depth += 1
            return
        if self._skip_depth:
            return
        if tag == "title":
            self._in_title = True
        elif tag == "h1":
            self._in_h1 = True
        elif tag in ("main", "article"):
            self._in_main += 1

    def handle_endtag(self, tag):
        tag = tag.lower()
        if tag in _SKIP_TEXT_TAGS and self._skip_depth:
            self._skip_depth -= 1
            return
        if self._skip_depth:
            return
        if tag == "title":
            self._in_title = False
        elif tag == "h1":
            self._in_h1 = False
        elif tag in ("main", "article") and self._in_main:
            self._in_main -= 1

    def handle_data(self, data):
        if self._skip_depth:
            return
        if self._in_title:
            self.title_parts.append(data)
        if self._in_h1:
            self.h1_parts.append(data)
        if self._in_main:
            self._main_parts.append(data)
        self.body_parts.append(data)


def _extract_doc(html_text, url_path):
    parser = _DocExtractor()
    parser.feed(html_text)
    raw_body = " ".join(parser._main_parts if parser._main_parts else parser.body_parts)
    body = re.sub(r"\s+", " ", raw_body).strip()
    raw_title = " ".join(parser.title_parts) or " ".join(parser.h1_parts)
    title = re.sub(r"\s+", " ", raw_title).strip() or url_path
    excerpt = parser.description or body[:240]
    doc = {"id": url_path, "url": url_path, "title": html_lib.unescape(title), "body": body, "excerpt": excerpt}
    if parser.lang:
        doc["lang"] = parser.lang
    return doc


def _list_html_files(root, exclude_dirs=None):
    root_abs = os.path.abspath(root)
    excludes = {os.path.abspath(d) for d in (exclude_dirs or [])}
    out = []
    for dirpath, dirnames, filenames in os.walk(root_abs):
        dirnames[:] = sorted(d for d in dirnames if os.path.abspath(os.path.join(dirpath, d)) not in excludes)
        for name in sorted(filenames):
            if name.lower().endswith(".html"):
                out.append(os.path.join(dirpath, name))
    return out


def _to_url_path(rel_file, base_url):
    route = rel_file.replace(os.sep, "/")
    if route == "index.html":
        route = ""
    elif route.endswith("/index.html"):
        route = route[: -len("index.html")]
    base = str(base_url or "/")
    if base.startswith(("http://", "https://")):
        parts = urlsplit(base)
        prefix = parts.path if parts.path.endswith("/") else parts.path + "/"
        joined = posixpath.normpath(prefix + route)
        if route == "" or route.endswith("/"):
            if not joined.endswith("/"):
                joined += "/"
        return f"{parts.scheme}://{parts.netloc}{joined}"
    prefix = base if base.startswith("/") else "/" + base
    if not prefix.endswith("/"):
        prefix += "/"
    joined = posixpath.join(prefix, route)
    return joined if (joined.startswith("/")) else "/" + joined


def _compute_build_hash(site_dir, exclude_dirs, base_url, enrich_path=None):
    h = hashlib.sha256()
    h.update(f"baseUrl:{base_url}\n".encode("utf-8"))
    if enrich_path and os.path.isfile(enrich_path):
        h.update(b"enrich:")
        with open(enrich_path, "rb") as fh:
            h.update(fh.read())
        h.update(b"\n")
    for path in _list_html_files(site_dir, exclude_dirs):
        rel = os.path.relpath(path, os.path.abspath(site_dir)).replace(os.sep, "/")
        h.update(rel.encode("utf-8"))
        h.update(b"\0")
        with open(path, "rb") as fh:
            h.update(fh.read())
        h.update(b"\0")
    return h.hexdigest()


def _build_index_from_html(
    *,
    site_dir,
    output_abs,
    base_url="/",
    exclude_dirs=None,
    builder_path=None,
    incremental=True,
    enrich_path=None,
    node_bin="node",
    start_dir=None,
):
    excludes = list(exclude_dirs or []) + [output_abs]
    build_hash = _compute_build_hash(site_dir, excludes, base_url, enrich_path) if incremental else None
    if (
        incremental
        and os.path.isfile(os.path.join(output_abs, "manifest.min.json"))
        and os.path.isfile(os.path.join(output_abs, HASH_FILE))
    ):
        with open(os.path.join(output_abs, HASH_FILE), encoding="utf-8") as fh:
            if fh.read().strip() == build_hash:
                return {"skipped": True, "hash": build_hash, "docs": 0}

    builder = _find_rangefind_build(builder_path=builder_path, start_dir=start_dir)
    if not builder:
        raise PluginError(
            "mkdocs-rangefind: rangefind-build binary not found. Install `rangefind-build` on PATH, "
            "build `rust/builder`, or set `builder_path` / `RANGEFIND_BUILD_BIN`."
        )

    parent = os.path.dirname(os.path.abspath(output_abs))
    os.makedirs(parent, exist_ok=True)
    stage_parent = tempfile.mkdtemp(prefix=".rangefind-stage-", dir=parent)
    staged_out = os.path.join(stage_parent, "index")
    try:
        docs_count = 0
        if builder["supports_html"] and not enrich_path:
            cmd = [builder["bin"], "html", "--input", site_dir, "--output", staged_out, "--base-url", base_url]
            res = subprocess.run(cmd, capture_output=True, text=True, check=False)
            if res.returncode != 0:
                raise PluginError(
                    f"mkdocs-rangefind: `rangefind-build html` failed (exit {res.returncode}).\n"
                    f"stderr:\n{res.stderr}"
                )
            with open(os.path.join(staged_out, "manifest.min.json"), encoding="utf-8") as fh:
                docs_count = int(json.load(fh).get("total", 0))
        else:
            docs = []
            for file_path in _list_html_files(site_dir, excludes):
                rel = os.path.relpath(file_path, os.path.abspath(site_dir))
                with open(file_path, encoding="utf-8") as fh:
                    html_text = fh.read()
                if _should_skip_html(rel, html_text):
                    continue
                docs.append(_extract_doc(html_text, _to_url_path(rel, base_url)))
            if not docs:
                raise PluginError(f"mkdocs-rangefind: no indexable HTML documents found in {site_dir}")

            input_jsonl = os.path.join(stage_parent, "docs.jsonl")
            with open(input_jsonl, "w", encoding="utf-8") as fh:
                for doc in docs:
                    fh.write(json.dumps(doc) + "\n")

            if enrich_path:
                enrich_script = (
                    "import { readFileSync, writeFileSync } from 'node:fs';"
                    "import { pathToFileURL } from 'node:url';"
                    "const [jsonl, enrichFile, baseUrl] = process.argv.slice(1);"
                    "const docs = readFileSync(jsonl, 'utf8').trim().split('\\n').map(l => JSON.parse(l));"
                    "const mod = await import(pathToFileURL(enrichFile).href);"
                    "const next = typeof mod.default === 'function' ? await mod.default(docs, { baseUrl }) : docs;"
                    "writeFileSync(jsonl, (Array.isArray(next) ? next : docs).map(d => JSON.stringify(d)).join('\\n'));"
                )
                eres = subprocess.run(
                    [node_bin, "--input-type=module", "-e", enrich_script, input_jsonl, os.path.abspath(enrich_path), base_url],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                if eres.returncode != 0:
                    raise PluginError(f"mkdocs-rangefind: enrich failed:\n{eres.stderr}")

            cmd = [builder["bin"], "--input", input_jsonl, "--output", staged_out]
            res = subprocess.run(cmd, capture_output=True, text=True, check=False)
            if res.returncode != 0:
                raise PluginError(
                    f"mkdocs-rangefind: `rangefind-build` failed (exit {res.returncode}).\n"
                    f"stderr:\n{res.stderr}"
                )
            docs_count = len(docs)

        if build_hash:
            with open(os.path.join(staged_out, HASH_FILE), "w", encoding="utf-8") as fh:
                fh.write(build_hash)
        if os.path.isdir(output_abs):
            shutil.rmtree(output_abs)
        elif os.path.exists(output_abs):
            os.remove(output_abs)
        os.replace(staged_out, output_abs)
        return {"skipped": False, "hash": build_hash, "docs": docs_count}
    finally:
        shutil.rmtree(stage_parent, ignore_errors=True)


def _resolve_assets_with_node(*, node_bin, project_dir, include_css=True):
    """Single Node call resolving JS, optional CSS, WASM, and optional core WASM."""
    script = (
        "const fs = require('node:fs');"
        "const path = require('node:path');"
        "const includeCss = process.argv[1] === '1';"
        "const tryResolve = s => { try { return require.resolve(s); } catch { return null; } };"
        "const js = tryResolve('rangefind/element');"
        "if (!js) { console.error('Cannot resolve rangefind/element'); process.exit(1); }"
        "const distDir = path.dirname(js);"
        "const sibling = name => { const p = path.join(distDir, name); return fs.existsSync(p) ? p : null; };"
        "const css = includeCss ? (tryResolve('rangefind/element.css') || sibling('rangefind-search.css')) : null;"
        "const wasm = tryResolve('rangefind/rangefind_wasm.wasm') || sibling('rangefind_wasm.wasm');"
        "const core_wasm = tryResolve('rangefind/rangefind_core.wasm') || sibling('rangefind_core.wasm');"
        "process.stdout.write(JSON.stringify({ js, css, wasm, core_wasm }));"
    )
    try:
        result = subprocess.run(
            [node_bin, "-e", script, "1" if include_css else "0"],
            cwd=project_dir,
            capture_output=True,
            text=True,
            check=False,
        )
    except FileNotFoundError as exc:
        raise PluginError(
            f"mkdocs-rangefind: could not run Node ('{node_bin}') to resolve assets. "
            f"Install Node.js or set explicit asset paths in mkdocs.yml. Original error: {exc}"
        )
    if result.returncode != 0 or not result.stdout.strip():
        raise PluginError(
            f"mkdocs-rangefind: could not resolve Rangefind assets from {project_dir}.\n"
            f"stderr:\n{result.stderr}"
        )
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        raise PluginError(f"mkdocs-rangefind: invalid asset resolution output: {exc}")


# ---- module-level pure helpers ------------------------------------------


def _project_dir(config):
    config_file = config.get("config_file_path")
    if config_file:
        return os.path.dirname(os.path.abspath(config_file))
    return os.getcwd()


def _node_binary(node_command):
    base = os.path.basename(node_command)
    if base in ("npx", "npx.cmd", "npx.exe"):
        directory = os.path.dirname(node_command)
        return os.path.join(directory, "node") if directory else "node"
    return node_command


def _require_file(path, project_dir):
    resolved = path if os.path.isabs(path) else os.path.join(project_dir, path)
    if not os.path.isfile(resolved):
        raise PluginError(f"mkdocs-rangefind: asset file not found: {resolved}")
    return resolved


def _attr(value):
    return (
        str(value)
        .replace("&", "&amp;")
        .replace('"', "&quot;")
        .replace("'", "&#39;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
    )


def _iter_safe_html_segments(output):
    """Yield (start, end, kind) slices outside comments, script, style, textarea, and pre."""
    length = len(output)
    i = 0
    raw_end = None
    while i < length:
        if raw_end is not None:
            m = re.search(rf"</{raw_end}\s*>", output[i:], re.IGNORECASE)
            if not m:
                return
            i += m.end()
            raw_end = None
            continue
        lt = output.find("<", i)
        if lt == -1:
            yield (i, length, "text")
            return
        if lt > i:
            yield (i, lt, "text")
        if output.startswith("<!--", lt):
            end = output.find("-->", lt + 4)
            i = length if end == -1 else end + 3
            continue
        gt = output.find(">", lt + 1)
        if gt == -1:
            yield (lt, length, "text")
            return
        tag = output[lt : gt + 1]
        yield (lt, gt + 1, "tag")
        m = re.match(r"<(script|style|textarea|pre)(?=[\s/>])", tag, re.IGNORECASE)
        if m and not re.search(r"/>\s*$", tag):
            raw_end = m.group(1).lower()
        i = gt + 1


def _find_safe_closing_tag(output, tag_name):
    target = f"</{tag_name}"
    last = -1
    for start, end, kind in _iter_safe_html_segments(output):
        if kind != "tag":
            continue
        snippet = output[start:end].lower()
        if snippet.startswith(target) and (len(snippet) == len(target) + 1 or snippet[len(target)] in " \t\n\r>"):
            last = start
    return last


def _find_safe_substring(output, needle):
    for start, end, kind in _iter_safe_html_segments(output):
        if kind != "tag":
            continue
        idx = output.find(needle, start, end)
        if idx != -1:
            return idx
    # Also allow literal matching across adjacent safe text/tag spans that do
    # not cross comments/rawtext/<pre>.
    pos = 0
    while pos < len(output):
        found = output.find(needle, pos)
        if found == -1:
            return -1
        for start, end, _ in _iter_safe_html_segments(output):
            if start <= found < end:
                return found
            if start > found:
                break
        pos = found + 1
    return -1


def _contains_safe_asset(output, href):
    needle = href.lower()
    for start, end, kind in _iter_safe_html_segments(output):
        if kind == "tag" and needle in output[start:end].lower():
            return True
    return False


def _inject_head(output, snippet):
    idx = _find_safe_closing_tag(output, "head")
    if idx != -1:
        return output[:idx] + snippet + "\n" + output[idx:]
    return _inject_body_end(output, snippet)


def _inject_body_end(output, snippet):
    idx = _find_safe_closing_tag(output, "body")
    if idx != -1:
        return output[:idx] + snippet + "\n" + output[idx:]
    return output + "\n" + snippet
