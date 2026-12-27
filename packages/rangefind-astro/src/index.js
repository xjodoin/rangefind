// Astro integration for Rangefind.
//
// Captures Astro's `base` and `site` in `astro:config:done`, builds the static
// search index in `astro:build:done` (via native `rangefind-build html`, with
// JS crawler fallback and content-hash incremental skipping), copies the
// client JS/CSS + WebAssembly runtime files into `assetsDir`, and hoists /
// deduplicates `<link rel="stylesheet">` and `<script type="module">` into
// `<head>` in every generated HTML file.

import { fileURLToPath } from "node:url";
import { isAbsolute, join, posix } from "node:path";
import { normalizeBaseUrl } from "./attrs.js";
import { buildIndexFromHtml, copyRangefindAssets, postProcessHtmlAssets } from "./builder.js";

const NAME = "rangefind";

function resolveUnderOut(outDir, subPath) {
  return isAbsolute(subPath) ? subPath : join(outDir, subPath);
}

function joinAssetUrl(baseUrl, subDir, filename) {
  const cleanDir = String(subDir).replace(/^\/+|\/+$/g, "");
  if (/^https?:\/\//i.test(baseUrl)) {
    const parsed = new URL(baseUrl);
    if (!parsed.pathname.endsWith("/")) parsed.pathname += "/";
    return new URL(`${cleanDir}/${filename}`, parsed).href;
  }
  const base = baseUrl.endsWith("/") ? baseUrl : `${baseUrl}/`;
  return posix.join(base, cleanDir, filename);
}

/**
 * @param {object} [options]
 * @param {boolean} [options.enabled=true] Set false to skip indexing entirely.
 * @param {boolean} [options.theme=false] Link the optional theme CSS in <head> on every page.
 * @param {string} [options.baseUrl] URL prefix/origin for result URLs (defaults to Astro `config.base` / `config.site`).
 * @param {string} [options.outputDir="rangefind"] Index output dir, relative to build output (or absolute).
 * @param {string} [options.assetsDir="_rangefind"] Client-asset dir, relative to build output (or absolute).
 * @param {object} [options.config] Rangefind builder config overrides.
 * @param {Function|string} [options.enrich] Optional async enrichment hook or module path.
 * @param {string} [options.builderPath] Explicit path to `rangefind-build`.
 * @param {boolean} [options.incremental=true] Skip rebuilding when HTML content hash is unchanged.
 * @returns {import("astro").AstroIntegration}
 */
export default function rangefindAstro(options = {}) {
  const {
    enabled = true,
    theme = false,
    baseUrl: explicitBaseUrl,
    outputDir = "rangefind",
    assetsDir = "_rangefind",
    config = null,
    enrich = null,
    builderPath = null,
    incremental = true
  } = options;

  let derivedBaseUrl = normalizeBaseUrl(explicitBaseUrl);

  return {
    name: NAME,
    hooks: {
      "astro:config:done": ({ config: astroConfig }) => {
        derivedBaseUrl = explicitBaseUrl != null
          ? normalizeBaseUrl(explicitBaseUrl)
          : normalizeBaseUrl(astroConfig?.base, astroConfig?.site);
      },

      "astro:build:done": async ({ dir, logger }) => {
        if (enabled === false) {
          logger.info("disabled (options.enabled === false); skipping index build");
          return;
        }
        if (!dir) {
          logger.warn("no static output directory for this build; skipping index build");
          return;
        }

        const outDir = fileURLToPath(dir);
        const indexOut = resolveUnderOut(outDir, outputDir);
        const assetsOut = resolveUnderOut(outDir, assetsDir);

        try {
          const result = await buildIndexFromHtml({
            root: outDir,
            output: indexOut,
            baseUrl: derivedBaseUrl,
            config,
            enrich,
            excludeDirs: [indexOut, assetsOut],
            builderPath,
            incremental
          });
          if (result.skipped) {
            logger.info(`index unchanged (hash ${result.hash.slice(0, 8)}); skipping rebuild`);
          } else {
            logger.info(`indexed ${result.docs} doc(s) from ${result.files} file(s) -> ${indexOut}`);
          }
        } catch (error) {
          logger.error(`index build failed: ${error?.message || error}`);
          throw error;
        }

        const copied = await copyRangefindAssets({ destDir: assetsOut, includeCss: true });
        logger.info(`copied search assets (${copied.join(", ")}) -> ${assetsOut}`);

        const cssHref = joinAssetUrl(derivedBaseUrl, assetsDir, "rangefind-search.css");
        const jsHref = joinAssetUrl(derivedBaseUrl, assetsDir, "rangefind-search.js");
        await postProcessHtmlAssets(outDir, { cssHref, jsHref, forceCss: Boolean(theme) });
      }
    }
  };
}
