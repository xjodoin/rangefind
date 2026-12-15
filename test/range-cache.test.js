import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { mixedPages } from "../rust/tools/parity/extra/mixed_pages.mjs";
import { createSearch, setFetchImplementation } from "../src/runtime.js";
import { decodeDocPagePointerRecord } from "../src/doc_pages.js";

async function fixture(t, { immutable = true, corrupt = null } = {}) {
  const root = await mkdtemp(join(tmpdir(), "rf-range-cache-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const rows = Array.from({ length: 230 }, (_, i) => ({ id: String(i), title: "Test " + i }));
  const docs = await mixedPages(root, rows);
  const files = new Map();
  async function register(path) {
    const bytes = await readFile(join(root, path));
    const hash = createHash("sha256").update(bytes).digest("hex").slice(0, 24);
    const key = immutable ? path.replace(".bin", "." + hash + ".bin") : path;
    files.set("/" + key, bytes);
    return key;
  }
  for (const table of [docs.pages, docs.extras]) {
    const meta = table.pointers;
    meta.file = await register(meta.file);
    const path = await register(table.packs_path + meta.pack_table[0]);
    meta.pack_table[0] = path.slice(table.packs_path.length);
  }
  const meta = docs.pages.pointers;
  const pos = meta.dataOffset + meta.recordBytes;
  const gap = decodeDocPagePointerRecord(files.get("/" + meta.file), pos, meta, meta.pack_table);
  const requests = [];
  setFetchImplementation(async (url, init) => {
    const [start, end] = init.headers.Range.slice(6).split("-").map(Number);
    const data = files.get(url.pathname);
    requests.push({ path: url.pathname, start, end });
    const body = Buffer.from(data.subarray(start, end + 1));
    if (corrupt === "payload" && url.pathname.includes("page-packs") && start < gap.offset) {
      body[gap.offset - start] ^= 1;
      corrupt = null;
    } else if (corrupt === "pointer" && url.pathname === "/" + meta.file && start < pos) {
      body[pos + meta.recordBytes - start - 1] ^= 1;
      corrupt = null;
    }
    return new Response(body, { status: 206, headers: { "Content-Range": `bytes ${start}-${end}/${data.length}` } });
  });
  t.after(() => setFetchImplementation(null));
  const manifest = { total: rows.length, directory: { root: "unused", pages: "unused" }, docs, features: { checksummedObjects: true } };
  const open = options => createSearch({ baseUrl: "https://example.test/", manifest, preview: true, ...options });
  return { requests, open };
}

test("merged primary and detail ranges serve skipped pages, trim hot prefixes and stay scoped to an open engine", async t => {
  const { requests, open } = await fixture(t);
  const e = await open({ preview: false });
  await e.hydrateRows([[0, 1], [192, 2]]);
  assert.equal(requests.length, 4);
  const [middle] = await e.hydrateRows([[96, 3]]);
  assert.equal(middle.details.level, 96);
  assert.equal(requests.length, 4);
  const [cached, fresh] = await e.hydrateRows([[8, 1], [229, 2]], { preview: true });
  assert.deepEqual([cached.id, fresh.id], ["8", "229"]);
  assert.equal(requests.length, 6);
  assert.ok(requests[4].start > requests[0].end);
  assert.ok(requests[5].start > requests[1].end);
  await (await open()).hydrateRows([[8, 1]]);
  assert.equal(requests.length, 8);
});

test("same-turn page selections share a contiguous pointer and payload request", async t => {
  const { requests, open } = await fixture(t);
  const e = await open();
  const rows = await Promise.all([0, 8, 11, 0].map(i => e.hydrateRows([[i, i]])));
  assert.deepEqual(rows.map(r => r[0].index), [0, 8, 11, 0]);
  assert.equal(requests.length, 2);
});

for (const mode of ["mutable", "disabled", "tiny"]) {
  test("no merged gap retained when cache is " + mode, async t => {
    const { requests, open } = await fixture(t, { immutable: mode !== "mutable" });
    const e = await open({ rangeCacheBytes: mode === "disabled" ? 0 : mode === "tiny" ? 1 : undefined });
    await e.hydrateRows([[0, 1], [11, 1]]);
    await e.hydrateRows([[8, 1]]);
    assert.equal(requests.length, 4);
  });
}

for (const corrupt of ["pointer", "payload"]) {
  test("skipped " + corrupt + " bytes are verified on use and refetched after a checksum error", async t => {
    const { requests, open } = await fixture(t, { corrupt });
    const e = await open();
    await e.hydrateRows([[0, 1], [11, 1]]);
    await assert.rejects(e.hydrateRows([[8, 1]]), /checksum mismatch/);
    assert.equal(requests.length, 2);
    assert.equal((await e.hydrateRows([[8, 1]]))[0].id, "8");
    assert.equal(requests.length, 4);
  });
}
