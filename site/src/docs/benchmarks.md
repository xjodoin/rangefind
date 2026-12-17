---
compatibility: 1.x
title: Static search benchmarks for Rangefind, Pagefind and Orama
lede: How fast can a new visitor find a French Wikipedia article by title?
description: Compare Rangefind, Pagefind and Orama on 10,000 French Wikipedia excerpts. See top-five accuracy, first and repeat query times, and bytes served for 51 titles.
order: 13
---

## Browser results

{{ benchmarkTable | safe }}

Rangefind ranked the requested article first for all 51 titles. It also had the lowest median first-query latency and transferred the fewest bytes. Pagefind found 50 targets in its top five. Orama loaded its full JSON index before the first search.

We measured the Rangefind 1.6.0 release candidate before the package version changed from 1.5.0. The [builder](https://github.com/xjodoin/rangefind/tree/v1.6.0/rust/builder) wrote 2.47 MB of compressed browser files for this corpus. [Try compact browser search](/basic/) to see how the reader fetches only the relevant files and matching records. Unrecognized words and advanced queries can trigger a WebAssembly download. Chrome rounded the median repeat time to zero at its timer resolution.

The first query includes loading the engine, opening the index and retrieving up to five matches. The repeat runs the same query again in the same tab. Times and bytes are medians except for the cold p95, the 49th fastest of 51 first queries. The first two columns after the engine count queries where the requested article ranked first or appeared anywhere in the top five.

## What the test measures

Each engine searched the same 10,000 French Wikipedia titles and the first 512 Unicode characters of each article body. A seeded sample selected 51 distinct articles with multiword titles between 8 and 48 characters. We replaced punctuation with spaces and kept accents. The target was the article's original ID.

Rangefind used its default bilingual analysis, Pagefind indexed French records and Orama used its French tokenizer. Each engine used its own ranking defaults. Orama loaded a serialized JSON database. Pagefind fetched result data and Rangefind read static files using byte ranges.

We opened a fresh browser context per title and engine. A local HTTP server counted runtime and index response bodies through the first result, including worker requests. It applied no HTTP compression. These measurements exclude headers, internet latency and the initial HTML shell. A fast response can still miss the target. This test measures title lookup on excerpts and cannot establish performance on full articles, open-ended queries or geographic searches.

## Pagefind ranking tests

We adapted six queries from [Pagefind’s integration tests](https://github.com/Pagefind/pagefind/tree/189c45f2c8544937d685aad71b0a5f3020f34f97/pagefind/integration_tests). Both engines matched all six expected result lists. Rangefind also matched all six after reversing document order. These tests check term frequency, title weighting, accents and dotted filenames. They exclude the upstream skipped proximity test.

Searching for “café” ranked the accented page first. Searching for “cafe” reversed the order and kept both results. A gallery image named `path.walk.trail.path.view.jpg` put its page third for “path”. Renaming the file to `photo.jpg` removed the gallery from the results.

## Orama games benchmark

We ran the [Orama project’s three queries](https://github.com/oramasearch/orama/tree/b030e1bd1d330327bad1483f2d9c88a9ea0d493c/benchmarks) on all 1,512 game records, including duplicates. The table shows median **warm** query times on Node 24.10.0 in microseconds.

| Query | Rangefind 1.6.0 | Orama 3.1.18 |
| --- | --- | --- |
| Legend of Zelda | 14.00 µs | 431.92 µs |
| Super Hero with rating ≥ 4 | 7.42 µs | 43.75 µs |
| Long query with rating ≥ 4 and Shooter genre | 6.79 µs | 190.75 µs |

Each of three trials used 20 warmups and 500 timed searches per engine and query, alternating engine order. We pooled the 1,500 samples. Rangefind reuses scored IDs for repeated text, applies the filters and returns fresh records. Orama searched its in-memory database. Rangefind returned 10, 4 and 3 records respectively. Orama returned 10 each time. Matching rules and result counts differ, so these timings describe repeated queries under each engine’s defaults.

In a separate cold Chrome check, the two filtered Rangefind searches transferred 75,845 and 121,418 bytes including the client. The compact files increased the games index on disk from 1.38 MB to 1.77 MB. See the [queries, result lists and trial statistics](https://github.com/xjodoin/rangefind/blob/v1.6.0/bench/site/projects.json).

## Reproduce the comparison

Download the [raw measurements](https://github.com/xjodoin/rangefind/blob/main/bench/site/results.json) to inspect every query, ranked ID list, timing and byte count. The [benchmark script](https://github.com/xjodoin/rangefind/blob/main/bench/site/compare.mjs) takes a UTF-8 JSONL file with one article per line and fields `id`, `title` and `body`. It uses the first 10,000 records. The original local Wikipedia extract is not bundled. Compare the normalized corpus SHA-256 in the report before comparing runs across snapshots.

```sh
npm ci && npm run build
cd bench/site && npm ci
CHROME_CHANNEL=chrome npm run bench -- /path/to/frwiki.jsonl
```
