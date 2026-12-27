// Zero-Rust prebuilt binary resolver and CLI router for `rangefind-build` and `rangefind-rs`.

import { spawnSync } from "node:child_process";
import { existsSync } from "node:fs";
import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";

const require = createRequire(import.meta.url);

export const PLATFORM_TARGETS = Object.freeze([
  Object.freeze({
    id: "darwin-arm64",
    pkg: "@xjodoin/rangefind-cli-darwin-arm64",
    rustTarget: "aarch64-apple-darwin",
    os: "darwin",
    cpu: "arm64",
    exe: ""
  }),
  Object.freeze({
    id: "darwin-x64",
    pkg: "@xjodoin/rangefind-cli-darwin-x64",
    rustTarget: "x86_64-apple-darwin",
    os: "darwin",
    cpu: "x64",
    exe: ""
  }),
  Object.freeze({
    id: "linux-x64-gnu",
    pkg: "@xjodoin/rangefind-cli-linux-x64-gnu",
    rustTarget: "x86_64-unknown-linux-gnu",
    os: "linux",
    cpu: "x64",
    libc: "glibc",
    exe: ""
  }),
  Object.freeze({
    id: "linux-arm64-gnu",
    pkg: "@xjodoin/rangefind-cli-linux-arm64-gnu",
    rustTarget: "aarch64-unknown-linux-gnu",
    os: "linux",
    cpu: "arm64",
    libc: "glibc",
    exe: ""
  }),
  Object.freeze({
    id: "win32-x64-msvc",
    pkg: "@xjodoin/rangefind-cli-win32-x64-msvc",
    rustTarget: "x86_64-pc-windows-msvc",
    os: "win32",
    cpu: "x64",
    exe: ".exe"
  })
]);

const ENV_OVERRIDE = {
  "rangefind-build": "RANGEFIND_BUILD_BIN",
  "rangefind-rs": "RANGEFIND_RS_BIN"
};

const WORKSPACE_REL = {
  "rangefind-build": ["rust", "builder", "target", "release"],
  "rangefind-rs": ["rust", "target", "release"]
};

const BUILD_COMMANDS = new Set(["build", "html", "polygons"]);
const QUERY_COMMANDS = new Set(["search", "suggest", "count", "info", "vector", "geo"]);

export function platformPackageFor(platform = process.platform, arch = process.arch) {
  return PLATFORM_TARGETS.find(target => target.os === platform && target.cpu === arch) || null;
}

function binaryFilename(toolName, platform = process.platform) {
  return platform === "win32" ? `${toolName}.exe` : toolName;
}

function probeBinary(candidate) {
  const probe = spawnSync(candidate, ["--help"], { stdio: "ignore" });
  return !probe.error;
}

/**
 * Resolve a Rangefind native binary in priority order:
 * 1. Explicit env override (`RANGEFIND_BUILD_BIN` / `RANGEFIND_RS_BIN`)
 * 2. Matching optionalDependencies package (`@xjodoin/rangefind-cli-<target>`)
 * 3. Local workspace Rust release build (walking up from `startDir`)
 * 4. System `PATH`
 */
export function resolveBinary(toolName, opts = {}) {
  const {
    platform = process.platform,
    arch = process.arch,
    env = process.env,
    startDir = process.cwd(),
    resolvePkg = specifier => require.resolve(specifier),
    exists = existsSync,
    probe = probeBinary
  } = opts;

  if (!ENV_OVERRIDE[toolName]) {
    throw new Error(`Unknown Rangefind binary "${toolName}". Expected "rangefind-build" or "rangefind-rs".`);
  }

  const exeName = binaryFilename(toolName, platform);
  const envKey = ENV_OVERRIDE[toolName];
  if (env[envKey]) {
    const explicit = env[envKey];
    if (exists(explicit)) return { bin: explicit, source: `env:${envKey}` };
    throw new Error(`${envKey} points to missing binary: ${explicit}`);
  }

  const target = platformPackageFor(platform, arch);
  if (target) {
    try {
      const pkgJsonPath = resolvePkg(`${target.pkg}/package.json`);
      const candidate = join(dirname(pkgJsonPath), "bin", exeName);
      if (exists(candidate)) return { bin: candidate, source: `package:${target.pkg}` };
    } catch {
      // Optional platform package is not installed; fall through.
    }
  }

  let dir = resolve(startDir);
  const relParts = WORKSPACE_REL[toolName];
  for (;;) {
    const candidate = join(dir, ...relParts, exeName);
    if (exists(candidate)) return { bin: candidate, source: "workspace" };
    const parent = dirname(dir);
    if (parent === dir) break;
    dir = parent;
  }

  if (probe(exeName)) {
    return { bin: exeName, source: "path" };
  }

  const targetLabel = target ? `${target.pkg} (${target.rustTarget})` : `${platform}-${arch}`;
  const cargoHint = toolName === "rangefind-build"
    ? "cargo install --locked --path rust/builder"
    : "cargo install --locked --path rust/rangefind --bin rangefind-rs";
  throw new Error(
    `Could not locate "${toolName}". Expected optional package ${targetLabel}, ` +
    `${envKey}, a workspace build, or "${exeName}" on PATH. ` +
    `Install the matching prebuilt package or build from source with: ${cargoHint}`
  );
}

/**
 * Route top-level `rangefind-cli` arguments to `rangefind-build` or `rangefind-rs`.
 */
export function routeCliArgs(argv) {
  const [cmd, ...rest] = argv;
  if (!cmd || cmd === "--help" || cmd === "-h" || cmd === "help") {
    return { builtin: "help" };
  }
  if (cmd === "--version" || cmd === "-v") {
    return { builtin: "version" };
  }
  if (BUILD_COMMANDS.has(cmd)) {
    return {
      tool: "rangefind-build",
      args: cmd === "build" ? rest : [cmd, ...rest]
    };
  }
  if (QUERY_COMMANDS.has(cmd)) {
    return {
      tool: "rangefind-rs",
      args: [cmd, ...rest]
    };
  }
  return { builtin: "unknown", command: cmd };
}

export function cliHelpText(version) {
  return `rangefind-cli ${version} — zero-Rust wrapper for rangefind-build and rangefind-rs

Usage:
  rangefind-cli html --input ./dist --output ./dist/_rangefind [options]
  rangefind-cli build --input docs.jsonl --output ./index [--config config.json]
  rangefind-cli polygons --output ./poly --input layer=zones.geojson.gz
  rangefind-cli search ./index '{"q":"static search","size":5}'
  rangefind-cli suggest ./index '{"q":"stat","size":5}'
  rangefind-cli count ./index '{"q":"static search"}'
  rangefind-cli info ./index
  rangefind-cli vector ./index '{"field":"embedding","vector":[...],"k":10}'
  rangefind-cli geo ./index '{"near":{"lat":45.5,"lon":-73.6}}'

Environment overrides:
  RANGEFIND_BUILD_BIN   Path to a custom rangefind-build binary
  RANGEFIND_RS_BIN      Path to a custom rangefind-rs binary`;
}

export function runBinary(toolName, args, opts = {}) {
  const { bin } = resolveBinary(toolName, opts);
  const result = spawnSync(bin, args, { stdio: "inherit" });
  if (result.error) throw result.error;
  if (result.signal) {
    process.kill(process.pid, result.signal);
    return 1;
  }
  return result.status ?? 0;
}
