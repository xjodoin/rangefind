import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import {
  PLATFORM_TARGETS,
  platformPackageFor,
  resolveBinary,
  routeCliArgs
} from "../index.js";

const PKG_DIR = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const REPO_ROOT = resolve(PKG_DIR, "../..");
const CLI_BIN = join(PKG_DIR, "bin", "rangefind-cli.js");
const PREP_SCRIPT = join(PKG_DIR, "scripts", "prepare_platform_packages.mjs");

test("PLATFORM_TARGETS covers all 5 release targets", () => {
  assert.equal(PLATFORM_TARGETS.length, 5);
  assert.equal(platformPackageFor("darwin", "arm64")?.pkg, "@xjodoin/rangefind-cli-darwin-arm64");
  assert.equal(platformPackageFor("darwin", "x64")?.pkg, "@xjodoin/rangefind-cli-darwin-x64");
  assert.equal(platformPackageFor("linux", "x64")?.pkg, "@xjodoin/rangefind-cli-linux-x64-gnu");
  assert.equal(platformPackageFor("linux", "arm64")?.pkg, "@xjodoin/rangefind-cli-linux-arm64-gnu");
  assert.equal(platformPackageFor("win32", "x64")?.pkg, "@xjodoin/rangefind-cli-win32-x64-msvc");
  assert.equal(platformPackageFor("freebsd", "x64"), null);
});

test("routeCliArgs maps build, query, help, version, and unknown commands", () => {
  assert.deepEqual(routeCliArgs([]), { builtin: "help" });
  assert.deepEqual(routeCliArgs(["--help"]), { builtin: "help" });
  assert.deepEqual(routeCliArgs(["--version"]), { builtin: "version" });
  assert.deepEqual(routeCliArgs(["build", "--input", "a.jsonl"]), {
    tool: "rangefind-build",
    args: ["--input", "a.jsonl"]
  });
  assert.deepEqual(routeCliArgs(["html", "--input", "./dist"]), {
    tool: "rangefind-build",
    args: ["html", "--input", "./dist"]
  });
  assert.deepEqual(routeCliArgs(["polygons", "--output", "./poly"]), {
    tool: "rangefind-build",
    args: ["polygons", "--output", "./poly"]
  });
  assert.deepEqual(routeCliArgs(["search", "./idx", "{}"]), {
    tool: "rangefind-rs",
    args: ["search", "./idx", "{}"]
  });
  assert.deepEqual(routeCliArgs(["info", "./idx"]), {
    tool: "rangefind-rs",
    args: ["info", "./idx"]
  });
  assert.deepEqual(routeCliArgs(["bogus"]), { builtin: "unknown", command: "bogus" });
});

test("resolveBinary honors env > optionalDependency > workspace > PATH priority", () => {
  const envHit = resolveBinary("rangefind-build", {
    env: { RANGEFIND_BUILD_BIN: "/custom/rangefind-build" },
    exists: p => p === "/custom/rangefind-build",
    probe: () => false
  });
  assert.deepEqual(envHit, { bin: "/custom/rangefind-build", source: "env:RANGEFIND_BUILD_BIN" });

  assert.throws(
    () => resolveBinary("rangefind-build", {
      env: { RANGEFIND_BUILD_BIN: "/missing/bin" },
      exists: () => false,
      probe: () => false
    }),
    /RANGEFIND_BUILD_BIN points to missing binary/
  );

  const pkgHit = resolveBinary("rangefind-rs", {
    platform: "linux",
    arch: "x64",
    env: {},
    resolvePkg: s => {
      assert.equal(s, "@xjodoin/rangefind-cli-linux-x64-gnu/package.json");
      return "/nm/@xjodoin/rangefind-cli-linux-x64-gnu/package.json";
    },
    exists: p => p === "/nm/@xjodoin/rangefind-cli-linux-x64-gnu/bin/rangefind-rs",
    probe: () => false
  });
  assert.deepEqual(pkgHit, {
    bin: "/nm/@xjodoin/rangefind-cli-linux-x64-gnu/bin/rangefind-rs",
    source: "package:@xjodoin/rangefind-cli-linux-x64-gnu"
  });

  const wsHit = resolveBinary("rangefind-build", {
    platform: "darwin",
    arch: "arm64",
    env: {},
    startDir: "/repo/packages/app",
    resolvePkg: () => { throw new Error("not installed"); },
    exists: p => p === "/repo/rust/builder/target/release/rangefind-build",
    probe: () => false
  });
  assert.deepEqual(wsHit, {
    bin: "/repo/rust/builder/target/release/rangefind-build",
    source: "workspace"
  });

  const pathHit = resolveBinary("rangefind-rs", {
    platform: "linux",
    arch: "arm64",
    env: {},
    startDir: "/isolated",
    resolvePkg: () => { throw new Error("not installed"); },
    exists: () => false,
    probe: name => name === "rangefind-rs"
  });
  assert.deepEqual(pathHit, { bin: "rangefind-rs", source: "path" });
});

test("CLI prints help and version", () => {
  const pkg = JSON.parse(readFileSync(join(PKG_DIR, "package.json"), "utf8"));
  const help = execFileSync(process.execPath, [CLI_BIN, "--help"], { encoding: "utf8" });
  assert.match(help, /rangefind-cli html --input/);
  const ver = execFileSync(process.execPath, [CLI_BIN, "--version"], { encoding: "utf8" }).trim();
  assert.equal(ver, pkg.version);
});

test("CLI invokes workspace binaries when present", { skip: !existsSync(join(REPO_ROOT, "rust/builder/target/release/rangefind-build")) }, () => {
  const out = execFileSync(process.execPath, [CLI_BIN, "html", "--help"], {
    cwd: REPO_ROOT,
    encoding: "utf8"
  });
  assert.match(out, /rangefind-build/i);
});

test("prepare_platform_packages generates valid platform package manifests", () => {
  const tmp = mkdtempSync(join(tmpdir(), "rf-cli-prep-"));
  try {
    const artifacts = join(tmp, "artifacts");
    const out = join(tmp, "out");
    for (const target of PLATFORM_TARGETS) {
      const dir = join(artifacts, target.id);
      mkdirSync(dir, { recursive: true });
      writeFileSync(join(dir, `rangefind-build${target.exe}`), "build-stub");
      writeFileSync(join(dir, `rangefind-rs${target.exe}`), "rs-stub");
    }
    const raw = execFileSync(process.execPath, [
      PREP_SCRIPT,
      "--artifacts-dir", artifacts,
      "--out-dir", out,
      "--version", "1.7.1"
    ], { encoding: "utf8" });
    const summary = JSON.parse(raw);
    assert.equal(summary.packages.length, 5);

    const linuxManifest = JSON.parse(readFileSync(join(out, "linux-x64-gnu", "package.json"), "utf8"));
    assert.equal(linuxManifest.name, "@xjodoin/rangefind-cli-linux-x64-gnu");
    assert.equal(linuxManifest.version, "1.7.1");
    assert.deepEqual(linuxManifest.os, ["linux"]);
    assert.deepEqual(linuxManifest.cpu, ["x64"]);
    assert.deepEqual(linuxManifest.libc, ["glibc"]);
    assert.ok(existsSync(join(out, "win32-x64-msvc", "bin", "rangefind-build.exe")));
    assert.ok(existsSync(join(out, "win32-x64-msvc", "bin", "rangefind-rs.exe")));
  } finally {
    rmSync(tmp, { recursive: true, force: true });
  }
});
