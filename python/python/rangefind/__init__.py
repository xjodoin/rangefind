"""Rangefind: zero-server static HTTP-Range search, IVF vectors, and geo/OSM."""

from __future__ import annotations

import json
import os
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple, Union

from . import _native

__version__: str = _native.__version__
__all__ = [
    "__version__",
    "Index",
    "open",
    "build",
    "build_html",
    "build_polygons",
]

PathLike = Union[str, os.PathLike[str]]
Fetcher = Callable[[str, List[Tuple[int, int]]], Optional[List[bytes]]]


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(
            req.full_url,
            code,
            f"Rangefind refused redirect ({code}) to {newurl}",
            headers,
            fp,
        )


def _make_http_fetcher(
    base_url: str,
    *,
    timeout: float = 30.0,
    allow_redirects: bool = False,
) -> Fetcher:
    base_origin = urllib.parse.urlsplit(base_url)
    expected_origin = (base_origin.scheme.lower(), base_origin.netloc.lower())
    opener = (
        urllib.request.build_opener()
        if allow_redirects
        else urllib.request.build_opener(_NoRedirectHandler())
    )

    def _fetch_one(url: str, rng: Optional[Tuple[int, int]]) -> Optional[bytes]:
        parsed = urllib.parse.urlsplit(url)
        if not allow_redirects and (parsed.scheme.lower(), parsed.netloc.lower()) != expected_origin:
            raise ValueError(f"Refusing cross-origin Rangefind request: {url}")
        headers = {"Accept-Encoding": "identity"}
        if rng is not None:
            offset, length = rng
            headers["Range"] = f"bytes={offset}-{offset + length - 1}"
        req = urllib.request.Request(url, headers=headers, method="GET")
        try:
            with opener.open(req, timeout=timeout) as resp:
                data = resp.read()
                if rng is not None and resp.status == 200:
                    offset, length = rng
                    return data[offset : offset + length]
                return data
        except urllib.error.HTTPError as err:
            if err.code == 404 and rng is None:
                return None
            raise

    def fetcher(url: str, ranges: List[Tuple[int, int]]) -> Optional[List[bytes]]:
        if not ranges:
            body = _fetch_one(url, None)
            return None if body is None else [body]
        out: List[bytes] = []
        for rng in ranges:
            chunk = _fetch_one(url, rng)
            if chunk is None:
                return None
            out.append(chunk)
        return out

    return fetcher


class Index:
    """Handle to a local or remote Rangefind static search index."""

    def __init__(self, inner: _native.NativeIndex, source: str) -> None:
        self._inner = inner
        self.source = source

    def __enter__(self) -> "Index":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def close(self) -> None:
        """Close the index and release cached pages."""
        self._inner.close()

    def call(self, method: str, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Call a raw Rangefind engine method with a JSON-serializable dict."""
        raw = self._inner.call_json(method, json.dumps(params or {}))
        return json.loads(raw)

    def info(self) -> Dict[str, Any]:
        """Return index metadata, totals, features, facets, vectors, and shards."""
        return json.loads(self._inner.manifest_json())

    def search(
        self,
        q: str = "",
        *,
        page: int = 1,
        size: int = 10,
        filters: Optional[Dict[str, Any]] = None,
        sort: Optional[Dict[str, Any]] = None,
        geo: Optional[Dict[str, Any]] = None,
        vector: Optional[Iterable[float]] = None,
        vector_field: Optional[str] = None,
        nprobe: Optional[int] = None,
        refine: Optional[bool] = None,
        highlight: Optional[bool] = None,
        typo: Optional[bool] = None,
        shards: Optional[Sequence[str]] = None,
        include_results: bool = True,
    ) -> Dict[str, Any]:
        """Run BM25F lexical, filtered, geo, or hybrid vector search."""
        params: Dict[str, Any] = {"q": q, "page": page, "size": size}
        if not include_results:
            params["includeResults"] = False
        if filters is not None:
            params["filters"] = filters
        if sort is not None:
            params["sort"] = sort
        if geo is not None:
            params["geo"] = geo
        if vector is not None:
            params["vector"] = [float(x) for x in vector]
        if vector_field is not None:
            params["vectorField"] = vector_field
        if nprobe is not None:
            params["nprobe"] = nprobe
        if refine is not None:
            params["refine"] = refine
        if highlight is not None:
            params["highlight"] = highlight
        if typo is not None:
            params["typo"] = typo
        if shards is not None:
            params["shards"] = list(shards)
        return self.call("search", params)

    def vector_search(
        self,
        field: str,
        vector: Iterable[float],
        *,
        k: int = 10,
        nprobe: Optional[int] = None,
        refine: Optional[bool] = None,
        filters: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Search a quantized IVF vector field (sq6, sq4, or int8)."""
        params: Dict[str, Any] = {
            "field": field,
            "vector": [float(x) for x in vector],
            "k": k,
        }
        if nprobe is not None:
            params["nprobe"] = nprobe
        if refine is not None:
            params["refine"] = refine
        if filters is not None:
            params["filters"] = filters
        return self.call("vectorSearch", params)

    def suggest(
        self,
        q: str,
        *,
        size: int = 10,
        hydrate: bool = False,
        filters: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Return search-as-you-type suggestions."""
        params: Dict[str, Any] = {"q": q, "size": size}
        if hydrate:
            params["hydrate"] = True
        if filters is not None:
            params["filters"] = filters
        return self.call("suggest", params)

    def count(
        self,
        q: str = "",
        *,
        filters: Optional[Dict[str, Any]] = None,
        geo: Optional[Dict[str, Any]] = None,
        shards: Optional[Sequence[str]] = None,
    ) -> Dict[str, Any]:
        """Return match count metadata (including `totalExact`)."""
        params: Dict[str, Any] = {"q": q}
        if filters is not None:
            params["filters"] = filters
        if geo is not None:
            params["geo"] = geo
        if shards is not None:
            params["shards"] = list(shards)
        return self.call("count", params)

    def geo_contains(
        self,
        lat: float,
        lon: float,
        *,
        layers: Optional[Sequence[str]] = None,
    ) -> Dict[str, Any]:
        """Return polygons containing `(lat, lon)` from a `geoPolygons` index."""
        params: Dict[str, Any] = {"lat": lat, "lon": lon}
        if layers is not None:
            params["layers"] = list(layers)
        return self.call("geoContains", params)

    def geo_intersects(
        self,
        min_lat: float,
        min_lon: float,
        max_lat: float,
        max_lon: float,
        *,
        layers: Optional[Sequence[str]] = None,
    ) -> Dict[str, Any]:
        """Return polygons/lines intersecting the bounding box."""
        params: Dict[str, Any] = {
            "minLat": min_lat,
            "minLon": min_lon,
            "maxLat": max_lat,
            "maxLon": max_lon,
        }
        if layers is not None:
            params["layers"] = list(layers)
        return self.call("geoIntersects", params)

    def osm_search(
        self,
        q: str = "",
        *,
        near: Optional[Dict[str, float]] = None,
        box: Optional[Dict[str, float]] = None,
        radius_meters: Optional[float] = None,
        page: int = 1,
        size: int = 10,
        filters: Optional[Dict[str, Any]] = None,
        shards: Optional[Sequence[str]] = None,
    ) -> Dict[str, Any]:
        """Run an OSM place, address, coordinate, or category search."""
        params: Dict[str, Any] = {"q": q, "page": page, "size": size}
        if near is not None:
            params["near"] = near
        if box is not None:
            params["box"] = box
        if radius_meters is not None:
            params["radiusMeters"] = radius_meters
        if filters is not None:
            params["filters"] = filters
        if shards is not None:
            params["shards"] = list(shards)
        return self.call("osm.search", params)

    def osm_reverse(
        self,
        lat: float,
        lon: float,
        *,
        radius_meters: Optional[float] = None,
        size: int = 10,
        filters: Optional[Dict[str, Any]] = None,
        shards: Optional[Sequence[str]] = None,
    ) -> Dict[str, Any]:
        """Reverse geocode `(lat, lon)` against an OSM index."""
        params: Dict[str, Any] = {"lat": lat, "lon": lon, "size": size}
        if radius_meters is not None:
            params["radiusMeters"] = radius_meters
        if filters is not None:
            params["filters"] = filters
        if shards is not None:
            params["shards"] = list(shards)
        return self.call("osm.reverseGeocode", params)


def open(
    source: PathLike,
    *,
    cache_budget_bytes: Optional[int] = None,
    timeout: float = 30.0,
    allow_redirects: bool = False,
    fetcher: Optional[Fetcher] = None,
) -> Index:
    """Open a local directory or HTTP(S) URL containing a Rangefind index."""
    raw_source = os.fspath(source)
    if raw_source.startswith(("http://", "https://")):
        base_url = raw_source if raw_source.endswith("/") else raw_source + "/"
        transport_fn = fetcher or _make_http_fetcher(
            base_url, timeout=timeout, allow_redirects=allow_redirects
        )
        inner = _native.NativeIndex.open_remote(base_url, transport_fn, cache_budget_bytes)
        return Index(inner, base_url)
    resolved = str(Path(raw_source).resolve())
    inner = _native.NativeIndex.open_local(resolved, cache_budget_bytes)
    return Index(inner, resolved)


def build(
    input_or_docs: Union[PathLike, Iterable[Dict[str, Any]]],
    output: PathLike,
    *,
    config: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Build a Rangefind index from a JSONL(.gz) path or an iterable of dicts."""
    out_dir = str(Path(output))
    cfg_json = json.dumps(config) if config is not None else None
    if isinstance(input_or_docs, (str, os.PathLike)):
        raw = _native.build_jsonl_json(str(Path(input_or_docs)), out_dir, cfg_json)
        return json.loads(raw)

    with tempfile.NamedTemporaryFile(
        mode="w", suffix=".jsonl", encoding="utf-8", delete=False
    ) as tmp:
        tmp_path = tmp.name
        for doc in input_or_docs:
            tmp.write(json.dumps(doc, ensure_ascii=False))
            tmp.write("\n")
    try:
        raw = _native.build_jsonl_json(tmp_path, out_dir, cfg_json)
        return json.loads(raw)
    finally:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass


def build_html(
    input_dir: PathLike,
    output: PathLike,
    *,
    config: Optional[Dict[str, Any]] = None,
    base_url: str = "/",
    exclude: Optional[Sequence[str]] = None,
    cache: Optional[PathLike] = None,
) -> Dict[str, Any]:
    """Build a Rangefind index directly from a directory of static HTML files."""
    cfg_json = json.dumps(config) if config is not None else None
    cache_str = str(Path(cache)) if cache is not None else None
    raw = _native.build_html_json(
        str(Path(input_dir)),
        str(Path(output)),
        cfg_json,
        base_url,
        list(exclude or []),
        cache_str,
    )
    return json.loads(raw)


def build_polygons(
    inputs: Union[Dict[str, PathLike], Sequence[Tuple[str, PathLike]]],
    output: PathLike,
    *,
    leaf_size: int = 32,
    branch_size: int = 32,
    scale: int = 100000,
) -> Dict[str, Any]:
    """Build a static `geoPolygons` STR R-tree index from GeoJSON(.gz) files."""
    pairs = (
        [(k, str(Path(v))) for k, v in inputs.items()]
        if isinstance(inputs, dict)
        else [(k, str(Path(v))) for k, v in inputs]
    )
    raw = _native.build_polygons_json(pairs, str(Path(output)), leaf_size, branch_size, scale)
    return json.loads(raw)
