# Shared routing comparison

Use the same OSM PBF per region for both builds. Supply the path to the
sibling indexer's release `build_roads` example as `BUILDER`. Build it with
`cargo build --locked --release -p rf-roads --example build_roads` in the
indexer's native directory. Set `DATA` to an absolute scratch path containing
the four named PBFs. Run from the Rangefind checkout with the normal npm
dependencies, Playwright Chromium and Python 3 installed.

```sh
set -eu
for region in andorra liechtenstein monaco luxembourg; do
  "$BUILDER" "$DATA/$region.pbf" "$DATA/$region/all" all
  "$BUILDER" "$DATA/$region.pbf" "$DATA/$region/shared" shared
done
npm run build:osm-demo
cargo build --manifest-path rust/mobile/Cargo.toml --locked --release
bench=scripts/route-shared
node "$bench/verify.mjs" "$DATA"
node "$bench/browser.mjs" "$DATA" > "$DATA/web.jsonl"
node "$bench/browser.mjs" "$DATA" 15 > "$DATA/delay.jsonl"
python3 "$bench/native.py" "$DATA" rust/mobile/target/release/librangefind_mobile.dylib > "$DATA/native.jsonl"
node "$bench/compare.mjs" "$DATA/web.jsonl" "$DATA/delay.jsonl" "$DATA/native.jsonl"
```

On Linux use the corresponding `.so`. The edge verifier compares sorted
multisets of directed shapes and encoded road attributes for each mode,
plus node counts and lookup tables. The identifiers of renumbered nodes and
cells are excluded. This check does not prove equivalence for every path.

The benchmark alternates arm order for eight trips per region and mode.
Arm 0 uses separate directories. Arm 1 uses a joint manifest. Both use
the same reader. A cold route starts after opening a fresh graph and
before any snap. Warm timings are the median of the next three queries.
The browser uses a loopback range server with HTTP caching disabled.
The optional delay applies per request and does not impose a bandwidth cap.
Browser bytes include the manifest and root. The native run measures
the host Rust library over local files and uses its per-route counters.
Keep results separate for each platform. Timings exclude initialization,
reported separately as `init`. The comparator checks within-engine geometry
hashes, distance rounded to centimetres and duration rounded to hundredths of
a second. It reports median, p95 and totals for each layout.

## Québec and frozen readers

Include a larger region by adding `quebec.pbf`, building `quebec/all`
and `quebec/shared` as above, and exporting `ROUTE_QUEBEC=1`. To run just
the province use `ROUTE_QUEBEC=only`. The Québec suite uses 24 pairs per
mode across urban, regional and intercity journeys. It includes the seven
walking trips whose equal-time paths changed with the joint partitioner.

Set `BASELINE_LIB` and `BASELINE_BUNDLE` to absolute paths of the previous
mobile library and browser bundle before running the commands. Without
these variables the same current reader opens both layouts. The new reader
can also be tested on separate indexes by pointing each candidate at the
corresponding independent mode. For timings use three passes, alternate
the order of layouts, and compare both median and p95 per region group.
The verifier compares the full ordered node, edge, shape and shortcut
streams, including directed references and all encoded restrictions.
The path comparator checks the two layouts within each runtime.
