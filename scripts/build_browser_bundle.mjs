// Search runs in the Rust module. Only the standalone map clients are bundled.
import { copyFile } from "node:fs/promises";
import { build } from "esbuild";

const outdir = "examples/osm-geo/public";
await Promise.all(["rangefind_wasm.mjs", "rangefind_wasm.wasm", "osm.mjs"].map(file =>
  copyFile("dist/" + file, outdir + "/" + file)));
await build({
  entryPoints: {
    "route.browser": "examples/osm-geo/clients/route.js",
    "pulsemesh.browser": "examples/osm-geo/clients/pulsemesh/index.js",
    "pulsemesh-libp2p.browser": "examples/osm-geo/clients/pulsemesh/libp2p.js",
    "pulsemesh-threads.browser": "examples/osm-geo/clients/pulsemesh/threads.js",
    "qr.browser": "examples/osm-geo/clients/qr.js"
  },
  outdir,
  bundle: true,
  minify: true,
  treeShaking: true,
  format: "esm",
  platform: "browser",
  target: "es2022",
  legalComments: "none"
});
