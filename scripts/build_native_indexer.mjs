import { copyFileSync, renameSync, rmSync } from "node:fs";
import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { resolve } from "node:path";

const cwd = fileURLToPath(new URL("../rust/indexer/", import.meta.url));
const dir = resolve(process.env.CARGO_TARGET_DIR || resolve(cwd, "target"));
execFileSync("cargo", ["build", "--release", "--locked", "--target-dir", dir], { cwd, stdio: "inherit" });
const artifact = process.platform === "win32" ? "rangefind_indexer.dll"
  : process.platform === "darwin" ? "librangefind_indexer.dylib" : "librangefind_indexer.so";
const output = resolve(cwd, "rangefind_indexer.node");
const tmp = output + "." + process.pid;
try {
  copyFileSync(resolve(dir, "release", artifact), tmp);
  renameSync(tmp, output);
} finally {
  rmSync(tmp, { force: true });
}
