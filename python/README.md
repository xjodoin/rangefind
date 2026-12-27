# rangefind (Python)

Native Rust bindings for **Rangefind 2.0**—zero-server static HTTP-Range search, hybrid IVF vectors (`sq6`, `sq4`, `int8`), Roaring facets/ranges, typo correction, CJK/multilingual analysis, and `geoPolygons`.

## Install

```sh
pip install rangefind
```

## Quickstart

Build an index directly from Python dicts (or a JSONL / `.jsonl.gz` path) and query it locally or over HTTP byte ranges:

```python
import rangefind

docs = [
    {"id": "1", "title": "Rangefind Static Search", "body": "Zero-server HTTP-Range BM25F.", "category": "docs"},
    {"id": "2", "title": "Static Vector RAG", "body": "Quantized IVF sq6 clusters on any CDN.", "category": "rag"},
]

rangefind.build(
    docs,
    "./index",
    config={"facets": [{"name": "category"}], "display": ["title", "category"]},
)

with rangefind.open("./index") as idx:
    hits = idx.search("vector rag", filters={"facets": {"category": ["rag"]}})
    print(hits["results"])
```

Remote HTTP-Range queries work with zero search server:

```python
with rangefind.open("https://osm.rangefind.dev/") as osm:
    print(osm.osm_search("Montréal", size=5)["results"])
```

*(Display `© OpenStreetMap contributors` attribution when showing OSM data.)*

## Build Static HTML or GeoJSON Polygons

```python
rangefind.build_html("./dist", "./dist/_rangefind")
rangefind.build_polygons({"zones": "./zones.geojson.gz"}, "./poly-index")
```

## License

MIT — [https://rangefind.dev](https://rangefind.dev) · [https://github.com/xjodoin/rangefind](https://github.com/xjodoin/rangefind)
