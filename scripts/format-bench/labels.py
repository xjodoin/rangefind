"""Generate private retrieval labels from source records, before reading any search results."""

import argparse
import gzip
import hashlib
import json
import random
import sys


def generate(corpus, count, limit):
    # A bounded reservoir per family avoids skew towards early, simple rows.
    families = ("name", "alias", "typo", "address", "access", "combined", "reverse")
    seen = dict.fromkeys(families, 0)
    rand = {k: random.Random("rangefind-v1-" + k) for k in families}
    groups = {k: [] for k in families}

    def add(kind, method, params):
        seen[kind] += 1
        group = groups[kind]
        item = dict(kind=kind, method=method, params=params, expected=row["id"])
        if len(group) < count:
            group.append(item)
        else:
            position = rand[kind].randrange(seen[kind])
            if position < count:
                group[position] = item

    for ordinal, line in enumerate(corpus):
        if limit and ordinal >= limit:
            break
        row = json.loads(line)
        if not row.get("id"):
            continue
        lat = row.get("geo_lat", row.get("lat"))
        lon = row.get("geo_lon", row.get("lon"))
        if lat is None or lon is None:
            continue
        near = dict(lat=lat, lon=lon)
        params = dict(near=near, size=5)
        name = row.get("name") or ""
        if (
            row.get("search_name")
            and 5 <= len(name) <= 64
            and any(c.isalpha() for c in name)
        ):
            add("name", "osm.search", dict(q=name, **params))
            if len(name) >= 8 and name.isascii() and name.isalpha():
                i = len(name) // 2
                if name[i] != name[i + 1]:
                    typo = name[:i] + name[i + 1] + name[i] + name[i + 2 :]
                    add("typo", "osm.search", dict(q=typo, **params))
            for alias in row.get("aliases") or ():
                if 4 <= len(alias) <= 64 and name.casefold() != alias.casefold():
                    add("alias", "osm.search", dict(q=alias, **params))
                    break
        if row.get("house_number") and row.get("street") and not row.get("unit"):
            q = str(row["house_number"]) + " " + row["street"]
            add("address", "osm.search", dict(q=q, **params))
        if row.get("geo_lat") is None or row.get("geo_lon") is None:
            continue
        # Reverse geocoding resolves addresses, not arbitrary POIs.
        if row.get("category") == "address" and row.get("house_number"):
            add("reverse", "osm.reverseGeocode", dict(**near, radiusMeters=50, size=5))
        attrs = row.get("details") or {}
        if attrs.get("wheelchair") in ("yes", "designated") and row.get("type"):
            facets = dict(type=[row["type"]], wheelchair=["yes", "designated"])
            for key in ("access", "combined"):
                if key == "combined":
                    if attrs.get("payment_contactless") != "yes":
                        break
                    facets = dict(facets, payment_contactless=["yes"])
                add(
                    key,
                    "search",
                    dict(
                        q="",
                        geo=dict(near=near, sort="distance"),
                        filters=dict(facets=facets),
                        size=5,
                    ),
                )
    queries = set()
    for group in groups.values():
        for item in group:
            token = hashlib.sha256(
                json.dumps(item["params"], sort_keys=True).encode()
            ).digest()
            if token not in queries:
                queries.add(token)
                yield item


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("corpus")
    p.add_argument("--count", type=int, default=80)
    p.add_argument("--limit", type=int, default=0)
    args = p.parse_args()
    with gzip.open(args.corpus) as f:
        json.dump(
            list(generate(f, args.count, args.limit)), sys.stdout, ensure_ascii=False
        )
