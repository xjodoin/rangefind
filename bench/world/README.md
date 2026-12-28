# Full-World Index Benchmark (`bench/world`)

Reproducible live benchmark for the full Rangefind world OSM index
(`https://osm.rangefind.dev/` — 310 shards, ~871M documents, 927 road graphs),
balanced across **6 continents, 10+ writing systems, 12 postal systems, and
diverse international address formats** to compete directly with Google Maps API.

Measures cold vs. warm latency, exact HTTP Range request counts, warm HTTP
requests (target `0`), wire bytes, shard/type correctness checks, concurrent
burst QPS, and shard manifest health.

## Usage

```sh
npm run bench:world
# or directly with flags:
node bench/world/run.mjs --base-url https://osm.rangefind.dev/ --warm-runs 2 --shard-sample 20
node bench/world/run.mjs --suites text,address,reverse,shards --no-write
node bench/world/run.mjs --suites route --warm-runs 1
node bench/world/run.mjs --cold-per-case --suites text,typo
```

## Suites

| Suite | API | What it checks |
|---|---|---|
| `text` | `engine.osm.search` | 32 global queries across 6 continents & 10 scripts (Latin, JP, KO, ZH, TH, AR, Devanagari, EL, Cyrillic, TR), landmarks, exonyms, megacities, category+city |
| `typo` | `engine.osm.search` (`typo: true`) | 12 global fuzzy/misspelled place & category queries with shard verification |
| `address` | `engine.osm.search` | 14 civic addresses (number-first, street-first, compound-suffix, designator-less) + 12 global postal formats (CA, US, UK, FR, DE, NL, JP, BR, MX, PL, AU, SG) |
| `suggest` | `engine.osm.suggest` | 15 global prefix autocomplete queries |
| `reverse` | `engine.osm.reverseGeocode` | 18 global coordinates across 6 continents including antimeridian |
| `geo` | `engine.search` (`geo.near` + facets) | 12 nearby category & accessibility facet queries |
| `route` | `openRouteCatalogUrl` | 13 routes (`car`, `bike`, `foot`, cross-border CH→FR) + 4×4 `car` Paris matrix |
| `concurrent` | Mixed `Promise.all` burst | 20 concurrent global queries (text, non-Latin, addresses, postcodes, suggest, reverse, geo) |
| `shards` | Shard `manifest.min.json` | Health checks across 20 priority mega/regional shards |

## Flags

- `--base-url <url>`: target index root (default `https://osm.rangefind.dev/`)
- `--suites <csv>`: subset of suites (`text,typo,address,suggest,reverse,geo,route,concurrent,shards`)
- `--warm-runs <n>`: warm repeats per case (default `2`)
- `--shard-sample <n>`: total shards sampled in `shards` suite (default `20`)
- `--cold-per-case`: open a fresh `WasmSearch` engine for every cold case in search suites
- `--timeout-ms <ms>`: per-request HTTP timeout (default `30000`)
- `--out-json <path>`: JSON report path (default `bench/world/results.json`)
- `--out-md <path>`: Markdown report path (default `bench/world/results.md`)
- `--no-write`: print summary to stdout without writing report files
