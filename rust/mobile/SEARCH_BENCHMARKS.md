# Native mobile pack reads

Measured on 2026-12-15 with a macOS arm64 release build of `rust/mobile` and Rust 1.95.0. The baseline is Rangefind `e09c011`. The new scheduler uses at most six simultaneous reads per search. It combines HTTP ranges on the same URL with a 256 KiB merged span limit. Extra payload is limited to 4 KiB and 20% above the sum of the requested lengths per merged GET. Local files retain exact reads.

## Controlled HTTP replay

From `rust/mobile`, run the following command five times and take the median for each mode.

```sh
cargo test --release --locked bench_mobile_pack -- --ignored --nocapture
```

The loopback server adds 20 ms per GET and returns deterministic bytes for the 17 document page ranges observed in the Andorra restaurant search. The test checks every byte in request order and the peak number of active requests. All checks passed.

| Host request shape | GETs before → after | Payload bytes before → after | Median ms before → after |
| --- | ---: | ---: | ---: |
| Individual requests, default | 17 → 15 | 97,622 → 99,308 | 76.6 → 73.5 |
| One request with 17 ranges | 17 → 15 | 97,622 → 99,308 | 416.0 → 75.1 |

The old host read the second shape serially. Both shapes now peak at six concurrent single-range GETs. The server needs no multipart support.

## Live query sample

For each query, open a fresh native `Search` with `baseUrl` set to `https://osm.rangefind.dev/`. Time `osm.search` with `{"q":query,"size":20,"shards":[shard]}` after open, excluding the root manifest. Count successful reads and sum response lengths at `Source::read` because the engine trace counts logical requests before coalescing. Compare ordered IDs from `results`. Five runs per version used the default request shape, alternating the order of the two builds. The CDN was shared and its cache state uncontrolled.

| Shard | Query | GETs before → after | Payload bytes before → after | Median ms before → after |
| --- | --- | ---: | ---: | ---: |
| andorra | Escaldes-Engordany | 7 → 7 | 38,047 → 38,047 | 330 → 375 |
| andorra | restaurant | 32 → 29 | 184,662 → 186,512 | 931 → 737 |
| albania | Tirana | 110 → 109 | 254,882 → 255,046 | 2,119 → 1,680 |
| andorra | hotel | 41 → 37 | 231,232 → 235,077 | 997 → 724 |

Ordered IDs matched on all 40 calls. Per four-query pass, GETs decreased from 190 to 182 and payload grew from 708,823 to 714,682 bytes (+0.83%). The seven-read locality query took longer in this small sample. Network timings are indicative and should be rechecked on physical phones.
