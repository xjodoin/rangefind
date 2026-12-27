"use strict";

// docusaurus-plugin-rangefind — index a built Docusaurus site with Rangefind
// (native `rangefind-build html` with JS crawler fallback and incremental
// content-hash skipping), copy JS/CSS + WebAssembly runtime files into
// `assetsDir`, inject the optional stylesheet into `headTags`, and inject the
// `<rangefind-search>` module script in `postBodyTags`.

const path = require("node:path");
const { buildIndexFromHtml, copyRangefindAssets } = require("./builder");

const DEFAULT_OUTPUT_DIR = "rangefind";
const DEFAULT_ASSETS_DIR = "_rangefind";
const ASSET_JS = "rangefind-search.js";
const ASSET_CSS = "rangefind-search.css";

function normalizeBaseUrl(baseUrl) {
  const value = String(baseUrl || "/");
  return value.endsWith("/") ? value : `${value}/`;
}

function normalizeDirSegment(dir, fallback) {
  const cleaned = String(dir ?? fallback).trim().replace(/^\/+|\/+$/g, "");
  return cleaned || fallback;
}

module.exports = function rangefindPlugin(context = {}, options = {}) {
  const enabled = options.enabled !== false;
  const theme = options.theme !== false;
  const assetsDir = normalizeDirSegment(options.assetsDir, DEFAULT_ASSETS_DIR);
  const rawOutputDir = options.outputDir || DEFAULT_OUTPUT_DIR;
  const outputDir = path.isAbsolute(rawOutputDir)
    ? rawOutputDir
    : normalizeDirSegment(rawOutputDir, DEFAULT_OUTPUT_DIR);
  const crawlConfig = options.config || null;
  const enrich = options.enrich || null;
  const builderPath = options.builderPath || null;
  const incremental = options.incremental !== false;

  const siteBaseUrl = normalizeBaseUrl(
    options.baseUrl != null ? options.baseUrl : context && context.siteConfig && context.siteConfig.baseUrl
  );

  return {
    name: "docusaurus-plugin-rangefind",

    async postBuild(props) {
      if (!enabled) return;

      const outDir = props.outDir;
      const crawlBaseUrl = normalizeBaseUrl(
        options.baseUrl != null
          ? options.baseUrl
          : props.baseUrl != null
            ? props.baseUrl
            : props.siteConfig && props.siteConfig.baseUrl != null
              ? props.siteConfig.baseUrl
              : siteBaseUrl
      );

      const output = path.isAbsolute(outputDir) ? outputDir : path.join(outDir, outputDir);
      const assetsOut = path.join(outDir, assetsDir);

      await buildIndexFromHtml({
        root: outDir,
        output,
        baseUrl: crawlBaseUrl,
        config: crawlConfig,
        enrich,
        excludeDirs: [output, assetsOut],
        builderPath,
        incremental
      });

      await copyRangefindAssets({ destDir: assetsOut, includeCss: true });
    },

    injectHtmlTags() {
      if (!enabled) return {};
      const result = {
        postBodyTags: [
          {
            tagName: "script",
            attributes: {
              type: "module",
              src: `${siteBaseUrl}${assetsDir}/${ASSET_JS}`
            }
          }
        ]
      };
      if (theme) {
        result.headTags = [
          {
            tagName: "link",
            attributes: {
              rel: "stylesheet",
              href: `${siteBaseUrl}${assetsDir}/${ASSET_CSS}`
            }
          }
        ];
      }
      return result;
    }
  };
};

module.exports.normalizeDirSegment = normalizeDirSegment;
module.exports.normalizeBaseUrl = normalizeBaseUrl;
