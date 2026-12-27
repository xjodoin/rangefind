// eleventy-plugin-rangefind — index a built Eleventy site with Rangefind
// (native `rangefind-build html`, JS crawler fallback, content-hash
// incremental skipping), stage JS/CSS + WebAssembly runtime files, derive
// defaults from `pathPrefix`, hoist/dedupe CSS & `<script type="module">` into
// `<head>`, and skip/debounce indexing during `--serve`.

import { join, posix } from "node:path";
import {
  buildIndexFromHtml,
  copyRangefindAssets,
  hoistRangefindHeadAssets
} from "./src/builder.js";
import { renderSearchMarkup } from "./src/render_markup.js";

function normalizePrefix(pathPrefix) {
  const raw = String(pathPrefix || "/").trim();
  if (!raw || raw === "/") return "/";
  const withLeading = raw.startsWith("/") ? raw : `/${raw}`;
  return withLeading.endsWith("/") ? withLeading : `${withLeading}/`;
}

function joinUrl(prefix, segment, trailingSlash = false) {
  const clean = String(segment || "").replace(/^\/+|\/+$/g, "");
  const joined = posix.join(normalizePrefix(prefix), clean);
  return trailingSlash ? (joined.endsWith("/") ? joined : `${joined}/`) : joined.replace(/\/+$/, "");
}

export function derivePrefixDefaults(pathPrefix, { outputDir = "rangefind", assetsDir = "_rangefind" } = {}) {
  const base = normalizePrefix(pathPrefix);
  return {
    baseUrl: base,
    src: joinUrl(base, outputDir, true),
    assetsBase: joinUrl(base, assetsDir, false)
  };
}

export default function rangefindPlugin(eleventyConfig, options = {}) {
  const {
    enabled = true,
    outputDir = "rangefind",
    assetsDir = "_rangefind",
    baseUrl,
    config = null,
    enrich = null,
    builderPath = null,
    incremental = true,
    src,
    assetsBase,
    theme = false,
    shortcodeName = "rangefindSearch",
    indexOnServe = false,
    serveDebounceMs = 500
  } = options;

  if (enabled === false) return;

  const prefixDefaults = derivePrefixDefaults(eleventyConfig.pathPrefix, { outputDir, assetsDir });
  const resolvedBaseUrl = baseUrl ?? prefixDefaults.baseUrl;
  const resolvedSrc = src ?? prefixDefaults.src;
  const resolvedAssetsBase = assetsBase ?? prefixDefaults.assetsBase;

  eleventyConfig.addShortcode(shortcodeName, (args = {}) =>
    renderSearchMarkup(args, { src: resolvedSrc, assetsBase: resolvedAssetsBase, theme })
  );

  // Move any emitted Rangefind stylesheet link out of <body> into <head> and
  // deduplicate repeated <script type="module"> tags on pages with >1 box.
  eleventyConfig.addTransform("rangefind-head-assets", (content, outputPath) => {
    if (typeof content !== "string" || !outputPath || !outputPath.toLowerCase().endsWith(".html")) {
      return content;
    }
    return hoistRangefindHeadAssets(content);
  });

  let serveTimer = null;

  eleventyConfig.on("eleventy.after", async ({ directories, dir, runMode } = {}) => {
    const outputRoot = directories?.output || dir?.output;
    if (!outputRoot) {
      throw new Error("eleventy-plugin-rangefind: could not determine Eleventy output directory from the eleventy.after event.");
    }

    const indexOut = join(outputRoot, outputDir);
    const assetDirAbs = join(outputRoot, assetsDir);

    // Always stage client assets so dev/serve pages can load the component.
    await copyRangefindAssets({ destDir: assetDirAbs, includeCss: true });

    const isServe = runMode === "serve" || runMode === "watch";
    if (isServe && !indexOnServe) return;

    const runBuild = async () => {
      await buildIndexFromHtml({
        root: outputRoot,
        output: indexOut,
        baseUrl: resolvedBaseUrl,
        config,
        enrich,
        excludeDirs: [indexOut, assetDirAbs],
        builderPath,
        incremental
      });
    };

    if (isServe && serveDebounceMs > 0) {
      if (serveTimer) clearTimeout(serveTimer);
      serveTimer = setTimeout(() => {
        serveTimer = null;
        runBuild().catch(err => console.warn(`eleventy-plugin-rangefind: ${err?.message || err}`));
      }, serveDebounceMs);
      serveTimer.unref?.();
      return;
    }

    await runBuild();
  });
}
