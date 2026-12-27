---
compatibility: 1.x
title: Static search benchmarks for Rangefind, Pagefind and Orama
lede: How fast can a new visitor find a French Wikipedia article by title?
description: Compare Rangefind, Pagefind and Orama on 10,000 French Wikipedia excerpts with fair Orama title boosts, raw and compressed wire bytes, latency percentiles, Recall@10, MRR@10, and NDCG@10.
order: 13
---

## Browser results

{{ benchmarkTable | safe }}

Rangefind ranked the requested article first across all 51 sampled title
queries while serving the fewest bytes and lowest cold latency. Pagefind
found 50 of 51 targets in the top five. Orama downloads its full serialized
index before answering the first search.

In the Rangefind 2.0 benchmark suite, both the browser harness
(`bench/site/compare.mjs`) and the competitive runner
(`bench/competitive/run.mjs`) measure **raw and gzip/brotli wire bytes**,
serve static files with `Accept-Ranges: bytes` and accurate `Content-Type`
headers, and configure fair Orama title boosts (`boost: { title: 5, body: 1 }`)
so ranking comparisons reflect real production tuning instead of unboosted
defaults.

The table above reflects the latest committed browser snapshot in
`bench/site/results.json`. For the newer 5-engine Chromium comparison
(Rangefind 2.0, Pagefind, MiniSearch, FlexSearch, and Orama) plus 100k-doc
scale, CJK precision, and IVF vector recall, see
[Engine comparisons](/docs/comparisons/). Re-run `bench/site/compare.mjs` after
rebuilding the Rangefind 2.0 native builder and WebAssembly package to refresh
the published `bench/site/results.json` numbers.

## What the test measures

Each engine searches the same 10,000 French Wikipedia titles and the first
512 Unicode characters of each article body. A seeded sample selects 51
distinct articles with multiword titles between 8 and 48 characters in the
browser suite (`bench/site/compare.mjs`), and 300 queries in the competitive
suite (`bench/competitive/run.mjs`).

Rangefind uses its default bilingual analysis (`multi-v1` / French config),
Pagefind indexes French records, and Orama uses its French tokenizer with
`boost: { title: 5, body: 1 }`. Each engine is tested in a fresh browser
context per query in `compare.mjs`; the local HTTP server sets
`Accept-Ranges: bytes`, reports raw bytes as well as gzip and brotli wire
sizes, and counts runtime and index response bodies including worker
requests.

## Competitive suite metrics (`bench/competitive/run.mjs`)

Run the unified reproducible suite on the bundled 10,000-article French
Wikipedia corpus (`bench/competitive/work/rf-docs.jsonl` and `queries.json`)
to compare Rangefind, Pagefind, and Orama side by side:

```sh
node bench/competitive/run.mjs
```

It outputs both JSON and a Markdown table covering:

- **Build time** (ms)
- **Index size** (raw bytes and gzip-compressed bytes)
- **Cold and warm latency** (p50 and p95 ms)
- **Cold requests and cold bytes** (raw and gzip)
- **Ranking quality**: Recall@10, MRR@10, and NDCG@10

## Pagefind ranking tests

We adapted six queries from [Pagefind’s integration tests](https://github.com/Pagefind/pagefind/tree/189c45f2c8544937d685aad71b0a5f3020f34f97/pagefind/integration_tests).
Both engines matched all six expected result lists. Rangefind also matched
all six after reversing document order. These tests check term frequency,
title weighting, accents, and dotted filenames.

Searching for “café” ranked the accented page first. Searching for “cafe”
reversed the order and kept both results. A gallery image named
`path.walk.trail.path.view.jpg` put its page third for “path”. Renaming the
file to `photo.jpg` removed the gallery from the results.

## Orama games benchmark (prior Node 24.10.0 snapshot)

The table below preserves the prior v1.6.0 Node 24.10.0 warm-query snapshot
on all 1,512 game records from the
[Orama project’s benchmarks](https://github.com/oramasearch/orama/tree/b030e1bd1d330327bad1483f2d9c88a9ea0d493c/benchmarks)
(median warm timings in microseconds):

| Query | Rangefind (prior snapshot) | Orama 3.1.18 |
| --- | --- | --- |
| Legend of Zelda | 14.00 µs | 431.92 µs |
| Super Hero with rating ≥ 4 | 7.42 µs | 43.75 µs |
| Long query with rating ≥ 4 and Shooter genre | 6.79 µs | 190.75 µs |

See the [queries, result lists, and trial statistics](https://github.com/xjodoin/rangefind/blob/main/bench/site/projects.json)
for full details.

## Reproduce the browser comparison

Download the [raw measurements](https://github.com/xjodoin/rangefind/blob/main/bench/site/results.json)
to inspect every query, ranked ID list, timing, and byte count. The
[benchmark script](https://github.com/xjodoin/rangefind/blob/main/bench/site/compare.mjs)
takes a UTF-8 JSONL file with one article per line and fields `id`, `title`,
and `body`. Compare the normalized `corpusSHA256` before comparing snapshots
across runs.

```sh
npm ci && npm run build
cd bench/site && npm ci
CHROME_CHANNEL=chrome npm run bench -- /path/to/frwiki.jsonl
```
