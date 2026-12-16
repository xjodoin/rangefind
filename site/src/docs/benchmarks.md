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

This run uses Rangefind 1.5.0. [Try compact browser search](/basic/) or [build a compatible index](https://github.com/xjodoin/rangefind/tree/v1.5.0/rust/builder). Its builder writes an additional 2.95 MB of compressed search data for this corpus. The browser downloads only the buckets needed to look up words and score documents, then reads the matching records. Unrecognized words and more complex requests can still trigger the full WebAssembly download. The local test does not measure the cost of multiple requests over a remote connection.

The first query includes loading the engine, opening the index and retrieving up to five matches. The repeat runs the same query again in the same tab. Times and bytes are medians except for the cold p95, the 49th fastest of 51 first queries. The first two columns after the engine count queries where the requested article ranked first or appeared anywhere in the top five.

## What the test measures

Each engine searched the same 10,000 French Wikipedia titles and the first 512 Unicode characters of each article body. A seeded sample selected 51 distinct articles with multiword titles between 8 and 48 characters. We replaced punctuation with spaces and kept accents. The target was the article's original ID.

Rangefind used its default bilingual analysis, Pagefind indexed French records and Orama used its French tokenizer. Each engine used its own ranking defaults. Orama loaded a serialized JSON database. Pagefind fetched result data and Rangefind read static files using byte ranges.

We opened a fresh browser context per title and engine. A local HTTP server counted runtime and index response bodies through the first result, including worker requests. It applied no HTTP compression. These measurements exclude headers, internet latency and the initial HTML shell. A fast response can still miss the target. This test measures title lookup on excerpts and cannot establish performance on full articles, open-ended queries or geographic searches.

## Reproduce the comparison

Download the [raw measurements](https://github.com/xjodoin/rangefind/blob/main/bench/site/results.json) to inspect every query, ranked ID list, timing and byte count. The [benchmark script](https://github.com/xjodoin/rangefind/blob/main/bench/site/compare.mjs) takes a UTF-8 JSONL file with one article per line and fields `id`, `title` and `body`. It uses the first 10,000 records. The original local Wikipedia extract is not bundled. Compare the normalized corpus SHA-256 in the report before comparing runs across snapshots.

```sh
npm ci && npm run build
cd bench/site && npm ci
CHROME_CHANNEL=chrome npm run bench -- /path/to/frwiki.jsonl
```
