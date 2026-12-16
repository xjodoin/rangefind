# OSM query quality

Run against a Rangefind index and the corresponding locality hints. Use a
snapshot to compare revisions. The live index changes as regions publish.
Each case opens a new engine and checks a cold query and a repeat on the
same engine. A failed assertion or request exits nonzero. Provide one or
more case IDs after the URLs to limit traffic.

```sh
npm run build
node rust/tools/wasm/quality/run.mjs https://osm.rangefind.dev/ https://rangefind.dev/map/locality-hints/ verified-civic-before-interpolation interpolated-212
```

The first 64 scenarios come from the historical map benchmark. Unanchored
regional searches specify their intended shard. Two expectations were
inconsistent with the data used for this run.

* A search scoped to united-kingdom must stay in that shard. The separate
  great-britain case verifies the same Birmingham search there too.
* OpenAddresses supplies an exact record for 214 Rue Libersan. Require a
  civic address with the right number and check interpolation separately
  at 212 on the same street.

For the December 15 snapshot, the unchanged historical assertions scored
47/64 before and 62/64 after on native Rust and Chromium. Both passed
66/66 with these corrections and the two additional cases. The snapshot
includes repaired UK objects and the candidate root uses verified geographic
bounds for 13 shards. Live results depend on publication of that root.

## Compare place filters

`places.json` contains 100 queries including French and English searches,
service combinations, route corridors, viewports, text and distance sorting,
pagination, autocomplete and reverse lookups. Use a pinned index and matching
hints. Search snapshots with the optional files under the Quebec geo manifest
exercise the optimized path. Other regions or older snapshots serve as controls.

```sh
PAIRS=4 node rust/tools/wasm/quality/compare-places.mjs "$INDEX" "$HINTS" service-wifi mixed-drive sdk-text-wc-wifi
```

Omit the IDs to run all cases. Each pair uses the same WASM binary and
alternates which path runs first. Each path opens a fresh engine, then runs
the query twice. JSON lines report query time after opening, requests,
response Content-Length totals, unknown lengths, failures and requested file
groups. Empty groups on a cold query mean no file was requested. A warm
query can reuse a cached file. The runner compares the full response except
diagnostic stats and exits on differences or failed reads. Use the separate
quality suite above to check relevance independently of equivalence.
