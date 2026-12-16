import { execFileSync } from "node:child_process";
import { cpSync, mkdtempSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const repo = fileURLToPath(new URL("../", import.meta.url));

// Only replace generated demo data after the native builder succeeds.
export function buildExample(output, input, config) {
  const tmp = mkdtempSync(join(dirname(output), ".rangefind-"));
  try {
    if (Array.isArray(input)) {
      writeFileSync(join(tmp, "docs.jsonl"), input.map(doc => JSON.stringify(doc)).join("\n"));
      input = join(tmp, "docs.jsonl");
    }
    if (typeof config === "object") {
      writeFileSync(join(tmp, "config.json"), JSON.stringify(config));
      config = join(tmp, "config.json");
    }
    execFileSync("cargo", ["run", "--release", "--locked", "--manifest-path",
      join(repo, "rust/builder/Cargo.toml"), "--", "--input", input,
      "--output", join(tmp, "index"), "--config", config], { stdio: "inherit" });
    rmSync(output, { recursive: true, force: true });
    renameSync(join(tmp, "index"), output);
  } finally {
    rmSync(tmp, { recursive: true, force: true });
  }
}
export function copyClient(dir) {
  for (const file of ["rangefind-search.css", "rangefind-search.js", "rangefind_wasm.wasm", "rangefind_wasm.mjs"]) {
    cpSync(join(repo, "dist", file), join(dir, file));
  }
}
if (resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const basic = join(repo, "examples/basic");
  buildExample(join(basic, "public/rangefind"), join(basic, "docs.jsonl"), join(basic, "rangefind.config.json"));
  // The component examples still use the full index with facets and filters.
  buildExample(join(basic, "public/text-index"), join(basic, "docs.jsonl"), {
    display: ["title", "body", "category", "tags", "year", "published", "featured"],
  });
  copyClient(join(basic, "public"));
}
