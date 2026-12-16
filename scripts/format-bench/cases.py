"""Generate local comparison cases from a shard and its original gzip corpus."""

import argparse
import gzip
import json
import random
import sys
from pathlib import Path


def cases(corpus, n):
    if n < 97:
        raise ValueError("Use a shard with at least 97 documents")
    rows = []
    names = []
    addr = []
    access = []
    cafes = []

    def add(label, method, **params):
        rows.append(dict(id=label, method=method, params=params))

    def near(d):
        return {"lat": d["geo_lat"], "lon": d["geo_lon"]}

    for line in corpus:
        d = json.loads(line)
        if d.get("geo_lat") is None or d.get("geo_lon") is None:
            continue
        if (
            isinstance(d.get("search_name"), str)
            and 5 < len(d["search_name"]) <= 36
            and len(names) < 10
        ):
            names.append(d)
        if (
            d.get("address")
            and d.get("house_number")
            and d.get("street")
            and len(addr) < 5
        ):
            addr.append(d)
        if d.get("type") in ("cafe", "restaurant", "pharmacy") and len(cafes) < 5:
            cafes.append(d)
        if (d.get("details") or {}).get("wheelchair") in ("yes", "limited") and len(
            access
        ) < 3:
            access.append(d)
    for i, d in enumerate(names[:4]):
        q = d["search_name"]
        add("text" + str(i), "search", q=q, size=8)
        add("autocomplete" + str(i), "suggest", q=q[:4], size=5)
        add(
            "near" + str(i),
            "search",
            q="",
            geo={"near": near(d), "sort": "distance"},
            size=20,
        )
        add(
            "reverse" + str(i),
            "osm.reverseGeocode",
            **near(d),
            radiusMeters=250,
            size=4,
        )
    for i, d in enumerate(addr[:3]):
        add(
            "address" + str(i),
            "osm.search",
            q=str(d["house_number"]) + " " + str(d["street"]),
            near=near(d),
            size=5,
        )
    for i, d in enumerate((cafes or names)[:3]):
        add(
            "category" + str(i),
            "search",
            q="",
            geo={"near": near(d), "sort": "distance"},
            filters={"facets": {"type": [d.get("type") or "cafe"]}},
            size=8,
        )
    for i, d in enumerate((access or names)[:2]):
        add(
            "access" + str(i),
            "search",
            q="",
            geo={"near": near(d), "sort": "distance"},
            filters={"facets": {"wheelchair": ["yes", "limited"]}},
            size=10,
        )
        add(
            "combined" + str(i),
            "osm.search",
            q="wheelchair-accessible cafe with contactless",
            near=near(d),
            size=10,
        )
    for i in range(3):
        indexes = [0, 1, 15, 16, 31, 32, 95, 96, n - 1, 0] + random.Random(
            42 + i
        ).sample(range(n), 10)
        add(
            "hydration" + str(i),
            "hydrateRows",
            rows=[[idx, 0] for idx in indexes],
            context={"preview": i == 0},
        )
    return rows


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("corpus", type=Path)
    parser.add_argument("shard", type=Path)
    args = parser.parse_args()
    manifest = json.loads((args.shard / "manifest.min.json").read_bytes())
    with gzip.open(args.corpus) as corpus:
        json.dump(cases(corpus, manifest["total"]), sys.stdout)
