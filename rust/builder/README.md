# Native JSONL builder

`rangefind-build` writes a searchable static directory from a plain or
gzip-compressed JSONL file. It uses the Rust analyzer and runs without a
JavaScript runtime. From the repository root, try the bundled example.

```sh
cargo build --release --locked --manifest-path rust/builder/Cargo.toml
rust/builder/target/release/rangefind-build \
  --input examples/basic/docs.jsonl \
  --config examples/basic/rangefind.config.json \
  --output rust/builder/target/example-index
cargo run --release --locked --manifest-path rust/Cargo.toml --bin rangefind-rs -- \
  search rust/builder/target/example-index '{"q":"static search"}'
```

Choose a new or empty output directory for every build. The builder stages
files beside the destination and publishes the directory only after the
entire input has passed validation. CLI input and output paths always take
precedence over paths in a shared config.

## Fields and storage

Supply one object per line. Each row needs a unique string or numeric `id`,
or a unique `url` if `id` is absent. Numeric IDs become strings. The default
schema indexes `title` and `body`, weights the title more heavily, and
indexes adjacent title pairs and triples. It generates prefix suggestions
from titles. A single query can score a phrase match and its component
terms. Array elements have independent phrase boundaries.

**Output is public.** Without a `display` list the complete input object
is stored in the search result, including any embeddings. Supply a list
to restrict payloads. Results always include `index`, `id`, `url` and
`title`. The example below indexes supplied vectors and omits them from
display fields.

```json
{
  "idPath": "id",
  "urlPath": "url",
  "display": ["title", "url", "body", "id"],
  "fields": [
    {"name": "title", "weight": 4.5, "b": 0.55, "phrase": true},
    {"name": "body", "weight": 1.0, "b": 0.75}
  ],
  "facets": [{"name": "section", "path": "meta.section"}],
  "numbers": [{"name": "published", "type": "date"}],
  "booleans": [{"name": "featured"}],
  "vectors": [{"name": "embedding", "path": "embedding", "dims": 384}]
}
```

Omit `vectors` for lexical search only. Every configured vector must have
the specified number of finite components and nonzero norm. The builder
normalizes supplied embeddings and quantizes them to signed bytes for
cosine search. It writes a single cluster with full dimensions in both
the cluster and refinement lanes. Queries scan the cluster. No model is
downloaded or executed.

- Paths may use dotted object keys. A field's path defaults to its name.
- `analysis` overlays the engine's default `multi-v1` profile. The title
  and body use BM25F, with `bm25fK1` defaulting to 1.2. Set `indexChars`
  on a field to bound the indexed text, or `bodyIndexChars` to set the
  fallback for all fields. Zero means unlimited.
- `suggest` defaults to true. Use false to omit title autocomplete.
- Facets support scalar and multivalued labels. Number types include
  `int`, `long`, `float`, `double` and `date`. Dates use ISO strings or
  milliseconds since the Unix epoch. Boolean fields take JSON booleans.
- `initialResultLimit` defaults to 20 and limits unfiltered empty-query
  browsing. `packBytes` targets 8 MiB by default. A member is never split.
  `docValueChunkSize` controls filter blocks, falling back to
  `docChunkSize` or 2,048.
- The standalone crate targets sites that fit in memory. It holds the
  input and term statistics in memory and builds a single complete index.
  Crawling, embedding generation, geographic indexes, incremental updates
  and remote publication are outside this CLI.

Run `cargo test --locked --manifest-path rust/builder/Cargo.toml` for
integration tests that build temporary indexes and query them with the
Rust engine.

## Browser text queries

With the default English/French analyzer the engine checks whether query
terms occur together. When the first analysis finds no matching documents,
it tries the other language before spelling correction. Rebuild an index to
enable this behavior. For up to 50,000 documents, the default analyzer
also gives a one-point bonus for exact spelling when multiple forms of
a folded ASCII word occur in the index. The bonus excludes stopwords,
preserves folded matches and treats decomposed accents as equivalent.

For text indexes with default analysis, the builder also writes
checksummed gzip buckets under `browser/`. Publish these files with the
manifest and serve them as binary data without HTTP content encoding.
They contain folded vocabulary from indexed fields and a second encoding
of the scored postings, increasing build size. Set `"browserText": false`
to omit them. The builder skips this optimization for vectors,
custom analysis, or more than 50,000 documents, 250,000 terms or 2 million
postings.

Use the named `createSearch({ baseUrl })` export with a trailing slash over
HTTPS or localhost, or use `createNodeSearch({ source })` for local files.
Queries of up to ten recognized words that fold to ASCII can run without
loading WebAssembly. Version 2 buckets support text plus numeric min/max,
boolean and facet filters. Values within a facet are ORed. Different fields
are ANDed. Only relevant checksummed column ranges are fetched. The engine
keeps a bounded cache of ranked document IDs and scores across filter and
page changes. Keep Wasm available for advanced queries, spelling correction
and unsupported indexes. The reader accepts version 1 buckets too. Rebuild
and ship both the client and the index together to enable the new features.
