import assert from "node:assert/strict";
import test from "node:test";
import { createHash } from "node:crypto";
import { gzipSync } from "node:zlib";
import { compactReader, createSearch, parseCompactBucketV3 } from "../rust/rangefind/js/rangefind_wasm.mjs";

const enc = new TextEncoder();

function encodeVarint(n, out) {
  let v = n;
  while (v >= 0x80) {
    out.push((v & 0x7f) | 0x80);
    v = Math.floor(v / 128);
  }
  out.push(v);
}

function commonPrefix(a, b) {
  let i = 0;
  while (i < a.length && i < b.length && a[i] === b[i]) i++;
  return i;
}

function sha256Hex(bytes) {
  return createHash("sha256").update(bytes).digest("hex");
}

function encodeBucketV3({ words = [], terms = [], hasWordMap = true, hasBlockMax = false }) {
  const sortedTerms = [...terms].sort((a, b) => Buffer.compare(Buffer.from(a.term), Buffer.from(b.term)));
  const termIndex = new Map(sortedTerms.map((t, i) => [t.term, i + 1]));
  const sortedWords = [...words].sort((a, b) => Buffer.compare(Buffer.from(a.word), Buffer.from(b.word)));

  const out = [0x52, 0x46, 0x42, 0x54, 0x03, (hasWordMap ? 1 : 0) | (hasBlockMax ? 2 : 0)];
  encodeVarint(hasWordMap ? sortedWords.length : 0, out);
  let prev = new Uint8Array(0);
  if (hasWordMap) {
    for (const w of sortedWords) {
      const wb = enc.encode(w.word);
      const shared = commonPrefix(prev, wb);
      encodeVarint(shared, out);
      encodeVarint(wb.length - shared, out);
      for (let i = shared; i < wb.length; i++) out.push(wb[i]);
      prev = wb;
      encodeVarint(w.en ? (termIndex.get(w.en) || 0) : 0, out);
      encodeVarint(w.fr ? (termIndex.get(w.fr) || 0) : 0, out);
    }
  }

  const payloads = [];
  encodeVarint(sortedTerms.length, out);
  prev = new Uint8Array(0);
  for (const t of sortedTerms) {
    const tb = enc.encode(t.term);
    const shared = commonPrefix(prev, tb);
    encodeVarint(shared, out);
    encodeVarint(tb.length - shared, out);
    for (let i = shared; i < tb.length; i++) out.push(tb[i]);
    prev = tb;

    const pBytes = [];
    let maxImpact = 0;
    if (!hasBlockMax) {
      let prevId = 0;
      for (const [id, impact] of t.postings) {
        if (impact > maxImpact) maxImpact = impact;
        encodeVarint(id - prevId, pBytes);
        encodeVarint(impact, pBytes);
        prevId = id;
      }
    } else {
      for (const block of t.blocks) {
        const bBytes = [];
        let bMax = 0;
        let prevId = 0;
        for (const [id, impact] of block) {
          if (impact > bMax) bMax = impact;
          if (impact > maxImpact) maxImpact = impact;
          encodeVarint(id - prevId, bBytes);
          encodeVarint(impact, bBytes);
          prevId = id;
        }
        encodeVarint(block.length, pBytes);
        encodeVarint(bMax, pBytes);
        encodeVarint(bBytes.length, pBytes);
        pBytes.push(...bBytes);
      }
    }
    const docFreq = hasBlockMax ? t.blocks.reduce((s, b) => s + b.length, 0) : t.postings.length;
    encodeVarint(maxImpact, out);
    encodeVarint(docFreq, out);
    encodeVarint(pBytes.length, out);
    payloads.push(pBytes);
  }
  for (const p of payloads) out.push(...p);
  return new Uint8Array(out);
}

function encodeRfvbV2({ name, kind, typeTag, width, words = 0, encoding = 0, start = 0, count, min = 0, data }) {
  const out = [0x52, 0x46, 0x56, 0x42];
  encodeVarint(2, out);
  const nb = enc.encode(name);
  encodeVarint(nb.length, out);
  for (const b of nb) out.push(b);
  out.push(kind, typeTag, width);
  encodeVarint(words, out);
  out.push(encoding);
  encodeVarint(start, out);
  encodeVarint(count, out);
  const minBuf = new ArrayBuffer(8);
  new DataView(minBuf).setFloat64(0, min, true);
  out.push(...new Uint8Array(minBuf));
  out.push(...data);
  return gzipSync(new Uint8Array(out));
}

function makeFixture({ encoding = "gzip", useBlockMax = true, useInitialResults = false } = {}) {
  const docs = Array.from({ length: 6 }, (_, i) => ({
    index: i,
    id: `doc-${i}`,
    title: `Doc ${i} café`,
    body: `Fast static search engine guide number ${i} with Montréal tips.`,
    url: `/docs/${i}/`
  }));
  const docGzs = docs.map(d => gzipSync(Buffer.from(JSON.stringify(d))));
  const packChunks = [];
  const docMeta = [];
  let off = 0;
  for (const gz of docGzs) {
    docMeta.push({ off, len: gz.length, sha: sha256Hex(gz) });
    packChunks.push(gz);
    off += gz.length;
  }
  const docPack = Buffer.concat(packChunks);
  const ptrBuf = Buffer.alloc(48 * docs.length);
  docMeta.forEach((m, i) => {
    const base = i * 48;
    ptrBuf.writeUInt32LE(0, base);
    ptrBuf.writeUInt32LE(m.off, base + 4);
    ptrBuf.writeUInt32LE(m.len, base + 8);
    Buffer.from(m.sha, "hex").copy(ptrBuf, base + 16);
  });

  // Single bucket v3 containing café/cafe, search, and stopword "the".
  const bucketRaw = encodeBucketV3({
    hasWordMap: true,
    hasBlockMax: useBlockMax,
    words: [
      { word: "cafe", en: "cafe", fr: "cafe" },
      { word: "search", en: "search", fr: "search" },
      { word: "the", en: null, fr: null }
    ],
    terms: [
      useBlockMax
        ? { term: "cafe", blocks: [[[0, 90], [2, 80]], [[4, 70], [5, 60]]] }
        : { term: "cafe", postings: [[0, 90], [2, 80], [4, 70], [5, 60]] },
      useBlockMax
        ? { term: "search", blocks: [[[0, 50], [1, 45]], [[2, 40], [3, 35], [4, 30], [5, 25]]] }
        : { term: "search", postings: [[0, 50], [1, 45], [2, 40], [3, 35], [4, 30], [5, 25]] }
    ]
  });
  const bucketBlob = encoding === "gzip" ? gzipSync(bucketRaw) : bucketRaw;
  const bucketDigest = sha256Hex(bucketBlob);

  // Build RFVB v2 columns:
  // - price: width=1 int (min=10): [10, 20, 30, 40, 50, null]
  const priceChunk = encodeRfvbV2({
    name: "price", kind: 2, typeTag: 2, width: 1, count: 6, min: 10,
    data: [1, 11, 21, 31, 41, 0]
  });
  // - category: dense facet bitset (encoding=0, width=4, words=1):
  //   0 -> bit 0 ("guides"), 1 -> bit 1 ("news"), 2 -> bits 0|1, 3 -> none, 4 -> bit 0, 5 -> bit 1
  const catData = new Uint8Array(6 * 4);
  const catView = new DataView(catData.buffer);
  [1, 2, 3, 0, 1, 2].forEach((mask, i) => catView.setUint32(i * 4, mask, true));
  const catChunk = encodeRfvbV2({
    name: "category", kind: 1, typeTag: 1, width: 4, words: 1, encoding: 0, count: 6,
    data: catData
  });
  // - tags: sparse facet (encoding=1, width=2)
  const tagLists = [[0], [1], [0, 1], [], [0], [1]];
  const tagPayload = [];
  const tagOffsets = [0];
  for (const list of tagLists) {
    encodeVarint(list.length, tagPayload);
    let prev = 0;
    for (const code of list) { encodeVarint(code - prev, tagPayload); prev = code; }
    tagOffsets.push(tagPayload.length);
  }
  const tagOffBuf = new Uint8Array((6 + 1) * 2);
  const tagOffView = new DataView(tagOffBuf.buffer);
  tagOffsets.forEach((o, i) => tagOffView.setUint16(i * 2, o, true));
  const tagChunk = encodeRfvbV2({
    name: "tags", kind: 1, typeTag: 1, width: 2, words: 0, encoding: 1, count: 6,
    data: [...tagOffBuf, ...tagPayload]
  });

  const dvPack = Buffer.concat([priceChunk, catChunk, tagChunk]);
  const manifest = {
    version: 1,
    total: docs.length,
    features: {},
    browserText: {
      version: 3,
      encoding,
      hashes: [{ sha256: bucketDigest, encoding }],
      stopwords: [["the"], ["le"]]
    },
    docs: {
      pointers: { file: "docs/pointers.bin", dataOffset: 0, recordBytes: 48, pack_table: ["0.bin"] }
    },
    facets: {
      category: [{ value: "guides", label: "Guides" }, { value: "news", label: "News" }],
      tags: [{ value: "a", label: "A" }, { value: "b", label: "B" }]
    },
    doc_values: {
      format: "rfdocvalues-v2",
      chunk_size: 6,
      fields: {
        price: {
          kind: "number",
          chunks: [{ pack: "0.bin", offset: 0, length: priceChunk.length, start: 0, count: 6, width: 1, min: 10, max: 50, checksum: { value: sha256Hex(priceChunk) } }]
        },
        category: {
          kind: "facet",
          chunks: [{ pack: "0.bin", offset: priceChunk.length, length: catChunk.length, start: 0, count: 6, width: 4, checksum: { value: sha256Hex(catChunk) } }]
        },
        tags: {
          kind: "facet",
          chunks: [{ pack: "0.bin", offset: priceChunk.length + catChunk.length, length: tagChunk.length, start: 0, count: 6, width: 2, checksum: { value: sha256Hex(tagChunk) } }]
        }
      }
    },
    ...(useInitialResults ? { initial_results: docs.slice(0, 6) } : {})
  };

  const files = new Map([
    ["https://idx.test/manifest.min.json", Buffer.from(JSON.stringify(manifest))],
    [`https://idx.test/browser/${bucketDigest}.bin`, Buffer.from(bucketBlob)],
    ["https://idx.test/docs/pointers.bin", ptrBuf],
    ["https://idx.test/docs/packs/0.bin", docPack],
    ["https://idx.test/doc-values/packs/0.bin", dvPack]
  ]);

  const requests = [];
  const transport = async (url, ranges = []) => {
    requests.push({ url, ranges });
    const data = files.get(url);
    if (!data) return null;
    if (!ranges.length) return [new Uint8Array(data)];
    return ranges.map(([s, l]) => new Uint8Array(data.subarray(s, s + l)));
  };

  const customFetch = async (url, init = {}) => {
    const data = files.get(url);
    const range = init.headers?.Range;
    requests.push({ url, range: range || null });
    if (!data) return new Response(null, { status: 404 });
    if (range) {
      const [, a, b] = /bytes=(\d+)-(\d+)/.exec(range).map(Number);
      const slice = data.subarray(a, b + 1);
      return new Response(slice, {
        status: 206,
        headers: { "Content-Range": `bytes ${a}-${a + slice.length - 1}/${data.length}`, "Content-Length": String(slice.length) }
      });
    }
    return new Response(data, { status: 200, headers: { "Content-Length": String(data.length) } });
  };

  return { manifest, files, requests, transport, customFetch, bucketDigest };
}

test("parseCompactBucketV3 decodes flat and block-max postings and rejects corruption", () => {
  const flat = encodeBucketV3({
    hasWordMap: true,
    hasBlockMax: false,
    words: [{ word: "alpha", en: "alpha", fr: null }],
    terms: [{ term: "alpha", postings: [[1, 10], [4, 25], [9, 5]] }]
  });
  const parsedFlat = parseCompactBucketV3(flat);
  assert.deepEqual(parsedFlat.words.get("alpha"), ["alpha", null]);
  assert.deepEqual(parsedFlat.getPostings("alpha"), [[1, 10], [4, 25], [9, 5]]);

  const blocked = encodeBucketV3({
    hasWordMap: true,
    hasBlockMax: true,
    words: [{ word: "beta", en: "beta", fr: "beta" }],
    terms: [{ term: "beta", blocks: [[[2, 99], [5, 50]], [[10, 40], [12, 30]]] }]
  });
  const parsedBlocked = parseCompactBucketV3(blocked);
  assert.deepEqual(parsedBlocked.getPostings("beta"), [[2, 99], [5, 50], [10, 40], [12, 30]]);

  assert.throws(() => parseCompactBucketV3(new Uint8Array([0, 1, 2, 3, 4, 0])), /magic/);
  assert.throws(() => parseCompactBucketV3(flat.subarray(0, 8)), /truncated|Corrupt/);
});

test("compactReader v3 coalesces pointer/doc reads, highlights client-side, and supports raw encoding", async () => {
  const fx = makeFixture({ encoding: "gzip", useBlockMax: true });
  const read = compactReader("https://idx.test/", fx.manifest, fx.transport);
  const res = await read({ q: "  CAFÉ’—€  ", page: 1, size: 10, highlight: true });
  assert.equal(res.stats.plannerLane, "browserText");
  assert.deepEqual(res.results.map(r => r.index), [0, 2, 4, 5]);
  assert.ok(res.results[0].highlights?.title?.ranges?.length > 0);
  // 1 bucket GET + 1 coalesced pointer Range GET + 1 coalesced doc-pack Range GET = 3 requests total!
  assert.equal(fx.requests.length, 3, `expected 3 coalesced requests, got ${JSON.stringify(fx.requests)}`);

  // Normalized cache hit triggers 0 extra HTTP requests.
  const cached = await read({ q: "cafe", page: 1, size: 10 });
  assert.deepEqual(cached.results.map(r => r.index), [0, 2, 4, 5]);
  assert.equal(fx.requests.length, 3);

  // Raw (uncompressed) v3 bucket works identically.
  const rawFx = makeFixture({ encoding: "raw", useBlockMax: false });
  const rawRead = compactReader("https://idx.test/", rawFx.manifest, rawFx.transport);
  const rawRes = await rawRead({ q: "search", page: 1, size: 10 });
  assert.equal(rawRes.total, 6);
});

test("compactReader serves manifest.initial_results with 0 HTTP requests", async () => {
  const fx = makeFixture({ useInitialResults: true });
  const read = compactReader("https://idx.test/", fx.manifest, fx.transport);

  const browse = await read({ q: "", page: 1, size: 3 });
  assert.equal(browse.results.length, 3);
  assert.equal(fx.requests.length, 0);

  // Query hits only the bucket (1 req), docs come straight from initial_results (0 doc reqs).
  const search = await read({ q: "search", page: 1, size: 6 });
  assert.equal(search.total, 6);
  assert.equal(fx.requests.length, 1);
  assert.ok(fx.requests[0].url.includes("/browser/"));
});

test("compactReader enforces RFVB v2 widths, dense/sparse facets, and returns 0 hits for unknown facet", async () => {
  const fx = makeFixture({ useBlockMax: true });
  const read = compactReader("https://idx.test/", fx.manifest, fx.transport);

  // Unknown facet MUST return 0 hits (empty array), NOT drop the filter!
  const unknown = await read({ q: "search", typo: false, filters: { facets: { category: ["does-not-exist"] } } });
  assert.deepEqual(unknown.results, []);
  assert.equal(unknown.total, 0);

  // Numeric width=1 column filter (price between 20 and 40 -> docs 1, 2, 3).
  const byPrice = await read({ q: "search", typo: false, filters: { numbers: { price: { min: 20, max: 40 } } } });
  assert.deepEqual(byPrice.results.map(r => r.index).sort(), [1, 2, 3]);

  // Dense facet bitset (encoding=0, width=4) -> "guides" matches docs 0, 2, 4.
  const byCat = await read({ q: "search", typo: false, filters: { facets: { category: ["guides"] } } });
  assert.deepEqual(byCat.results.map(r => r.index).sort(), [0, 2, 4]);

  // Sparse facet (encoding=1, width=2) -> "b" matches docs 1, 2, 5.
  const byTag = await read({ q: "search", typo: false, filters: { facets: { tags: ["b"] } } });
  assert.deepEqual(byTag.results.map(r => r.index).sort(), [1, 2, 5]);
});

test("compactReader rejects SHA-256 mismatch even with parallel decompression", async () => {
  const fx = makeFixture({ useBlockMax: false });
  // Flip one byte in the gzipped bucket payload.
  const key = `https://idx.test/browser/${fx.bucketDigest}.bin`;
  const bad = Buffer.from(fx.files.get(key));
  bad[bad.length - 1] ^= 0xff;
  fx.files.set(key, bad);
  const read = compactReader("https://idx.test/", fx.manifest, fx.transport);
  await assert.rejects(read({ q: "search" }), /checksum|digest|corrupt|invalid/i);
});

test("createSearch with allowCompact:true stays zero-WASM and fetches only manifest.min.json", async () => {
  const fx = makeFixture({ useInitialResults: true });
  const engine = await createSearch({ baseUrl: "https://idx.test/", allowCompact: true, fetch: fx.customFetch });
  try {
    const res = await engine.search({ q: "search", highlight: true });
    assert.equal(res.total, 6);
    assert.equal(res.stats.plannerLane, "browserText");
    assert.ok(res.results[0].highlights?.body);
    assert.ok(fx.requests.some(r => r.url.endsWith("/manifest.min.json")));
    assert.equal(fx.requests.some(r => r.url.endsWith("/manifest.json")), false);
  } finally {
    engine.close();
  }
});

test("createSearch falls back to manifest.json when manifest.min.json returns 404", async () => {
  const fx = makeFixture({ useInitialResults: true });
  fx.files.set("https://idx.test/manifest.json", fx.files.get("https://idx.test/manifest.min.json"));
  fx.files.delete("https://idx.test/manifest.min.json");
  const engine = await createSearch({ baseUrl: "https://idx.test/", allowCompact: true, fetch: fx.customFetch });
  try {
    const res = await engine.search({ q: "search" });
    assert.equal(res.total, 6);
    assert.equal(res.stats.plannerLane, "browserText");
    assert.ok(fx.requests.some(r => r.url.endsWith("/manifest.min.json")));
    assert.ok(fx.requests.some(r => r.url.endsWith("/manifest.json")));
  } finally {
    engine.close();
  }
});
