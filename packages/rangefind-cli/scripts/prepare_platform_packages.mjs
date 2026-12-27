#!/usr/bin/env node
// Assemble @xjodoin/rangefind-cli-<platform> npm packages from CI-built native binaries.
//
// Expected layout inside --artifacts-dir:
//   <artifacts-dir>/<target.id>/rangefind-build[.exe]
//   <artifacts-dir>/<target.id>/rangefind-rs[.exe]
//
// Usage:
//   node packages/rangefind-cli/scripts/prepare_platform_packages.mjs \
//     --artifacts-dir ./artifacts --out-dir ./dist-cli [--version 1.7.1]

import { chmodSync, copyFileSync, existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { PLATFORM_TARGETS } from "../index.js";

const here = dirname(fileURLToPath(import.meta.url));
const pkgRoot = resolve(here, "..");
const repoRoot = resolve(pkgRoot, "../..");

function parseArgs(argv) {
  const opts = {
    artifactsDir: null,
    outDir: null,
    version: JSON.parse(readFileSync(join(pkgRoot, "package.json"), "utf8")).version,
    allowPartial: false
  };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === "--artifacts-dir") opts.artifactsDir = resolve(argv[++i]);
    else if (arg === "--out-dir") opts.outDir = resolve(argv[++i]);
    else if (arg === "--version") opts.version = argv[++i];
    else if (arg === "--allow-partial") opts.allowPartial = true;
    else throw new Error(`Unknown option: ${arg}`);
  }
  if (!opts.artifactsDir || !opts.outDir) {
    throw new Error("Usage: prepare_platform_packages.mjs --artifacts-dir <dir> --out-dir <dir> [--version <ver>] [--allow-partial]");
  }
  return opts;
}

const opts = parseArgs(process.argv.slice(2));
const licensePath = join(repoRoot, "LICENSE");
const created = [];

for (const target of PLATFORM_TARGETS) {
  const srcDir = join(opts.artifactsDir, target.id);
  const buildSrc = join(srcDir, `rangefind-build${target.exe}`);
  const rsSrc = join(srcDir, `rangefind-rs${target.exe}`);
  if (!existsSync(buildSrc) || !existsSync(rsSrc)) {
    if (opts.allowPartial) continue;
    throw new Error(`Missing binaries for ${target.id} in ${srcDir}`);
  }

  const outPkgDir = join(opts.outDir, target.id);
  const outBinDir = join(outPkgDir, "bin");
  mkdirSync(outBinDir, { recursive: true });

  const buildDst = join(outBinDir, `rangefind-build${target.exe}`);
  const rsDst = join(outBinDir, `rangefind-rs${target.exe}`);
  copyFileSync(buildSrc, buildDst);
  copyFileSync(rsSrc, rsDst);
  if (!target.exe) {
    chmodSync(buildDst, 0o755);
    chmodSync(rsDst, 0o755);
  }

  const manifest = {
    name: target.pkg,
    version: opts.version,
    description: `Prebuilt Rangefind native CLI binaries (${target.rustTarget}) for rangefind-cli.`,
    license: "MIT",
    repository: {
      type: "git",
      url: "git+https://github.com/xjodoin/rangefind.git"
    },
    homepage: "https://rangefind.dev/docs/cli-mcp/",
    os: [target.os],
    cpu: [target.cpu],
    ...(target.libc ? { libc: [target.libc] } : {}),
    files: ["bin/", "README.md", "LICENSE"],
    preferUnplugged: true
  };
  writeFileSync(join(outPkgDir, "package.json"), JSON.stringify(manifest, null, 2) + "\n");
  writeFileSync(
    join(outPkgDir, "README.md"),
    `# ${target.pkg}\n\nPrebuilt \`rangefind-build\` and \`rangefind-rs\` binaries for \`${target.rustTarget}\`.\nInstall \`rangefind-cli\` instead of installing this package directly.\n`
  );
  if (existsSync(licensePath)) copyFileSync(licensePath, join(outPkgDir, "LICENSE"));
  created.push({ id: target.id, pkg: target.pkg, dir: outPkgDir });
}

if (!created.length) {
  throw new Error(`No platform packages were generated from ${opts.artifactsDir}`);
}
console.log(JSON.stringify({ version: opts.version, packages: created }, null, 2));
