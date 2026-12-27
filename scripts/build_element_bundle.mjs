#!/usr/bin/env node

// Bundles the <rangefind-search> custom element (and the runtime it imports)
// into a single minified, tree-shaken ESM file (with OSM/Maps dead-code
// eliminated), and minifies the optional theme CSS alongside it.

import { copyFileSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { resolve } from "node:path";
import { build, transform } from "esbuild";

const outdir = resolve("dist");
mkdirSync(outdir, { recursive: true });

await build({
  entryPoints: [resolve("ui/rangefind_search_element.js")],
  outfile: resolve(outdir, "rangefind-search.js"),
  bundle: true,
  minify: true,
  treeShaking: true,
  format: "esm",
  platform: "browser",
  target: "es2022",
  sourcemap: false,
  legalComments: "none",
  define: {
    __RANGEFIND_OSM__: "false"
  },
  banner: {
    js: "// Rangefind <rangefind-search> web component. Light DOM + headless; optional theme: dist/rangefind-search.css."
  }
});

const rawCss = readFileSync(resolve("ui/rangefind-search.css"), "utf8");
const minCss = await transform(rawCss, {
  loader: "css",
  minify: true,
  legalComments: "none",
  target: "es2022"
});
writeFileSync(resolve(outdir, "rangefind-search.css"), minCss.code);

const demoDir = resolve("examples/basic/public");
try {
  mkdirSync(demoDir, { recursive: true });
  copyFileSync(resolve(outdir, "rangefind-search.js"), resolve(demoDir, "rangefind-search.js"));
  copyFileSync(resolve(outdir, "rangefind-search.css"), resolve(demoDir, "rangefind-search.css"));
} catch {
  // The example directory may not exist in a published package; ignore.
}

console.log("Built minified dist/rangefind-search.js and dist/rangefind-search.css");
