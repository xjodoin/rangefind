# Rangefind + Hugo

Add fast, serverless search to a Hugo site. No search server, no client-side
index download — just a static index served with HTTP Range requests.

## How this works

Hugo is a single Go binary with no JS plugin system, so Rangefind runs right
after `hugo`: Hugo builds your site to `public/`, and the native
`rangefind-build html` indexer turns that built HTML into a packed static
index under `public/rangefind/`.

## Prerequisites

- **`rangefind-build`** (native Rust indexer): build from this repo with
  `cargo build --release --manifest-path rust/builder/Cargo.toml` or place
  `rangefind-build` on your `PATH`.
- **Client assets** from `rangefind` (`>= 1.7.1`, Node >= 22).

## 1. Build the index

Run Hugo, then invoke `rangefind-build html` on `public/`:

```bash
hugo --minify && rangefind-build html --input public --output public/rangefind --base-url /
```

Replace `public` with your `publishDir` if changed, and adjust `--base-url` to
match your Hugo `baseURL` path (e.g. `/blog/` or `https://example.com/`).

If your installed `rangefind-build` binary does not yet include the `html`
subcommand, extract your pages into `docs.jsonl` (`{id, url, title, body, excerpt}`)
and run:

```bash
rangefind-build --input docs.jsonl --output public/rangefind
```

## 2. Stage ALL client & WebAssembly assets

Copy the web component, optional theme CSS, **and the `.wasm` runtime files**
into Hugo's `static/` directory (Hugo copies `static/` verbatim to the site
root):

```bash
cp node_modules/rangefind/dist/rangefind-search.js   static/rangefind-search.js
cp node_modules/rangefind/dist/rangefind-search.css  static/rangefind-search.css
cp node_modules/rangefind/dist/rangefind_wasm.wasm   static/rangefind_wasm.wasm
if [ -f node_modules/rangefind/dist/rangefind_core.wasm ]; then
  cp node_modules/rangefind/dist/rangefind_core.wasm static/rangefind_core.wasm
fi
```

(Any host serving `.bin` and `.wasm` files should preserve byte ranges — do not
gzip-transcode `.bin` files.)

## 3. Add the partial

Copy [`layouts/partials/rangefind-search.html`](layouts/partials/rangefind-search.html)
into your site at `layouts/partials/rangefind-search.html`.

**Split `<head>` + `<body>` (recommended):**

```go-html-template
{{/* In <head> of baseof.html */}}
{{ partial "rangefind-search.html" (dict "page" . "part" "head" "theme" true) }}

{{/* Anywhere in your header or layout (CSS/JS are deduped via .Store) */}}
{{ partial "rangefind-search.html" (dict "page" . "placeholder" "Search docs…" "hotkey" true) }}
```

**Single call (still deduplicates CSS/JS per page):**

```go-html-template
{{ partial "rangefind-search.html" . }}
```

### Partial options (when passing a `dict`)

| Key | Default | Description |
| --- | --- | --- |
| `page` | — | Hugo `Page` context (enables per-page CSS/JS deduplication via `.Store`). |
| `part` | `"all"` | `"all"`, `"head"` (CSS + JS only), or `"element"` (`<rangefind-search>` only). |
| `src` | `"rangefind/"` | Index base URL (passed through `relURL`). |
| `assetsBase` | `""` | Subdirectory under `static/` holding the JS/CSS/WASM files. |
| `theme` | `true` | Emit `rangefind-search.css` link. |
| `placeholder` | `"Search the docs"` | Input placeholder text. |
| `router`, `hotkey`, `highlight`, `suggest` | unset | Boolean or `"auto"` attributes (`false` emits `name="false"`). |
| `attrs` | `{}` | Extra `<rangefind-search>` attributes (e.g. `dict "input-class" "w-full" "page-size" 8`). |

## Verify it works

```bash
cd verify
hugo --minify
rangefind-build html --input public --output public/rangefind --base-url /
node --test test.mjs
```

`verify/test.mjs` imports `createNodeSearch` from `rangefind/node`, serves
`public/` over a Range-capable HTTP server, and asserts that searching for
`xylophone` returns the second post.
