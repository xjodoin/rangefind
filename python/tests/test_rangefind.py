import functools
import http.server
import json
import os
import re
import threading
from pathlib import Path

import pytest

import rangefind


def test_version():
    assert rangefind.__version__ == "2.0.1"


def test_build_and_search_dicts_with_facets_and_context_manager(tmp_path: Path):
    idx_dir = tmp_path / "idx"
    docs = [
        {"id": "a", "title": "Montreal Metro", "body": "Rapid transit guide", "category": "transit", "year": 2024},
        {"id": "b", "title": "Static Search", "body": "HTTP range BM25F engine", "category": "search", "year": 2026},
    ]
    manifest = rangefind.build(
        docs,
        idx_dir,
        config={
            "facets": [{"name": "category"}],
            "numbers": [{"name": "year"}],
            "display": ["title", "category", "year"],
        },
    )
    assert manifest["total"] == 2

    with rangefind.open(idx_dir) as idx:
        info = idx.info()
        assert info["total"] == 2
        res = idx.search("transit", filters={"facets": {"category": ["transit"]}, "numbers": {"year": {"min": 2023}}})
        assert [r["id"] for r in res["results"]] == ["a"]
        cnt = idx.count("search")
        assert cnt["total"] == 1
        sug = idx.suggest("mon", size=5)
        assert len(sug.get("suggestions", [])) >= 1
    with pytest.raises(RuntimeError, match="closed"):
        idx.search("transit")


def test_build_html_and_remote_http_range(tmp_path: Path):
    site_dir = tmp_path / "site"
    site_dir.mkdir()
    (site_dir / "index.html").write_text(
        "<html><body><h1>Rangefind Python</h1><p>Native PyO3 static search over HTTP range requests.</p></body></html>",
        encoding="utf-8",
    )
    out_dir = tmp_path / "html-idx"
    manifest = rangefind.build_html(site_dir, out_dir)
    assert manifest["total"] == 1

    class RangeHandler(http.server.SimpleHTTPRequestHandler):
        def do_GET(self):
            rng = self.headers.get("Range")
            if not rng:
                return super().do_GET()
            path = self.translate_path(self.path)
            if not os.path.isfile(path):
                self.send_error(404)
                return
            data = Path(path).read_bytes()
            m = re.match(r"bytes=(\d+)-(\d*)", rng)
            start = int(m.group(1))
            end = min(int(m.group(2)) if m.group(2) else len(data) - 1, len(data) - 1)
            chunk = data[start : end + 1]
            self.send_response(206)
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
            self.send_header("Content-Length", str(len(chunk)))
            self.end_headers()
            self.wfile.write(chunk)

        def log_message(self, fmt, *args):
            pass

    handler = functools.partial(RangeHandler, directory=str(out_dir))
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with rangefind.open(f"http://127.0.0.1:{port}/") as idx:
            res = idx.search("PyO3 HTTP range", size=5)
            assert res["total"] == 1
            assert res["results"][0]["title"] == "Rangefind Python"
    finally:
        server.shutdown()
        server.server_close()


def test_cjk_dakuten_and_vectors_sq6(tmp_path: Path):
    cjk_dir = tmp_path / "cjk"
    rangefind.build(
        [
            {"id": "ja_hashi", "title": "はし", "body": "はし 箸"},
            {"id": "ja_bashi", "title": "ばし", "body": "ばし 橋"},
        ],
        cjk_dir,
        config={"analysis": {"languages": ["ja", "en"]}},
    )
    with rangefind.open(cjk_dir) as idx:
        hits = [r["id"] for r in idx.search("はし")["results"]]
        assert hits == ["ja_hashi"]

    vec_dir = tmp_path / "vec"
    dims = 32
    docs = []
    for i in range(64):
        v = [0.0] * dims
        v[i % dims] = 1.0
        docs.append({"id": f"v{i}", "title": f"Vec {i}", "embedding": v})
    rangefind.build(
        docs,
        vec_dir,
        config={
            "vectors": [{"name": "embedding", "dims": dims, "encoding": "sq6", "hadamard": True}],
            "display": ["title"],
            "browserText": False,
        },
    )
    probe = [0.0] * dims
    probe[7] = 1.0
    with rangefind.open(vec_dir) as idx:
        res = idx.vector_search("embedding", probe, k=3, nprobe=4)
        ids = [r["id"] for r in res["results"]]
        assert "v7" in ids


def test_build_polygons_and_geo_contains(tmp_path: Path):
    geojson_path = tmp_path / "zones.geojson"
    geojson_path.write_text(
        json.dumps(
            {
                "type": "FeatureCollection",
                "features": [
                    {
                        "type": "Feature",
                        "id": "z1",
                        "properties": {"kind": "park", "name": "Test Park"},
                        "geometry": {
                            "type": "Polygon",
                            "coordinates": [[[-71.0, 47.0], [-70.5, 47.0], [-70.5, 47.5], [-71.0, 47.5], [-71.0, 47.0]]],
                        },
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    poly_dir = tmp_path / "poly"
    manifest = rangefind.build_polygons({"zones": geojson_path}, poly_dir)
    assert manifest["geoPolygons"]["feature_count"] == 1

    with rangefind.open(poly_dir) as idx:
        hit = idx.geo_contains(47.2, -70.7)
        assert hit["matches"][0]["id"] == "z1"
