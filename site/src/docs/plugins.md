---
compatibility: 1.x and 0.x reference
title: Plugins and integrations
lede: Build static indexes directly with the native Rust `rangefind-build html` workflow, or inspect legacy 0.x JavaScript plugins.
description: Native Rangefind 2.0 HTML indexing (`rangefind-build html`), WebAssembly asset staging, Eleventy/Astro/Docusaurus/MkDocs/Hugo integration patterns, and legacy 0.x plugin notes.
order: 10
---

In **Rangefind 2.0**, the recommended path for any static site generator
(Eleventy, Astro, Docusaurus, MkDocs, Hugo, or custom pipelines) is the native
Rust builder (`rangefind-build html` for built HTML directories, or
`rangefind-build --input docs.jsonl --output ./out/rangefind` when exporting
structured JSONL with embeddings or custom fields).

Every integration follows the same three steps at the end of your build:

1. **Index the output** into static, immutable files under `/rangefind/`.
2. **Stage the runtime and WebAssembly assets** in `/_rangefind/`:
   `rangefind-search.js`, `rangefind-search.css`, `rangefind_wasm.mjs`, and
   `rangefind_wasm.wasm` (served with `Content-Type: application/wasm`).
3. **Mount `<rangefind-search>`** once in your layout, loading
   `rangefind-search.js` as a single `<script type="module">` tag.

## How this site is built (Eleventy + native builder)

This documentation site uses Eleventy with its own `eleventy.after` hook in
`site/eleventy.config.js`:

- Clears stale `_site/rangefind/` output before each build (`eleventy.before`).
- Extracts clean prose, `headings`, `description`, and `lang` from rendered
  HTML via `site/html_extract.js`.
- Computes batched, content-hash-cached MiniLM embeddings using
  `@huggingface/transformers` 4.x (stored in `site/.cache/embeddings.json`).
- Runs the prebuilt native `rust/builder/target/release/rangefind-build` binary
  (falling back to `cargo run --release` only when missing).
- Copies `rangefind-search.js`, `rangefind-search.css`, `rangefind_wasm.mjs`,
  and `rangefind_wasm.wasm` into `_site/_rangefind/`.
- Loads `rangefind-search.js` once in `base.njk` rather than once per
  shortcode invocation.

## Native HTML crawling (all generators)

For Hugo, Astro, Docusaurus, MkDocs, or any tool that emits HTML files:

```sh
rangefind-build html ./dist --output ./dist/rangefind
```

When you also want custom embeddings, computed metadata, or custom JSON
schemas, export JSONL and invoke the JSONL builder directly:

```sh
rangefind-build --input docs.jsonl --output ./dist/rangefind --config rangefind.config.json
```

See [Build configuration](../build-configuration/) for field weights,
`display` allowlists, facets, numbers, booleans, and vector declarations.
Add `data-rangefind-*` attributes to your templates to scope content regions
(`data-rangefind-body`), drop chrome or subtrees (`data-rangefind-ignore`),
and extract metadata, filters, or sort values.

## Legacy 0.x JavaScript plugins

The npm and PyPI plugins below target the older **0.x** JavaScript crawler API
and remain documented for existing 0.x installations. They are **not** used to
build this site.

### Eleventy (0.x)

```bash
npm install eleventy-plugin-rangefind
```

```js
// eleventy.config.js
import rangefind from "eleventy-plugin-rangefind";

export default function (eleventyConfig) {
  eleventyConfig.addPlugin(rangefind, {
    baseUrl: "/",
    src: "/rangefind/",
    assetsBase: "/_rangefind"
  });
}
```

```njk
{% raw %}{% rangefindSearch placeholder="Search…", hotkey=true %}{% endraw %}
```

### Astro (0.x)

```bash
npm install rangefind-astro
```

```js
// astro.config.mjs
import { defineConfig } from "astro/config";
import rangefind from "rangefind-astro";

export default defineConfig({ integrations: [rangefind()] });
```

```astro
---
import RangefindSearch from "rangefind-astro/RangefindSearch.astro";
---
<RangefindSearch placeholder="Search…" hotkey />
```

### Docusaurus (0.x)

```bash
npm install docusaurus-plugin-rangefind
```

```js
// docusaurus.config.js
plugins: [["docusaurus-plugin-rangefind", { baseUrl: "/" }]]
```

### MkDocs (0.x)

```bash
pip install mkdocs-rangefind
```

```yaml
# mkdocs.yml
plugins:
  - rangefind
```

### Hugo (0.x CLI)

```bash
hugo && npx rangefind@0.6.2 build ./public
```

See `integrations/hugo/` in the repository for copy-in partials. For all new
sites, migrate to Rangefind 2.0's native `rangefind-build` and stage
`rangefind_wasm.wasm` beside the client scripts.
