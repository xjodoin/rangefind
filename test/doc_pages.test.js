import assert from "node:assert/strict";
import test from "node:test";
import {
  buildDocPagePointerTable,
  decodeDocPagePointerRecord,
  decodeDocPageColumns,
  encodeDocPageColumns,
  DOC_PAGE_ENCODING,
  DOC_PAGE_POINTER_FORMAT,
  parseDocPagePointerHeader,
  parseDocPagePointerPage
} from "../src/doc_pages.js";

const checksum = { algorithm: "sha256", value: "c".repeat(64) };

test("doc page pointer table uses a distinct generic display-page format", () => {
  const { buffer, meta } = buildDocPagePointerTable([
    { pack: "0000.hash.bin", offset: 128, length: 256, logicalLength: 1024, checksum }
  ], new Map([["0000.hash.bin", 0]]));

  assert.equal(meta.format, DOC_PAGE_POINTER_FORMAT);
  assert.deepEqual(parseDocPagePointerHeader(buffer), meta);
  const decoded = decodeDocPagePointerRecord(buffer, meta.dataOffset, meta, ["0000.hash.bin"]);
  assert.equal(decoded.pack, "0000.hash.bin");
  assert.equal(decoded.offset, 128);
  assert.equal(decoded.length, 256);
  assert.deepEqual(decoded.checksum, checksum);

  const parsed = parseDocPagePointerPage(buffer, { packTable: ["0000.hash.bin"] });
  assert.equal(parsed.format, DOC_PAGE_POINTER_FORMAT);
  assert.equal(parsed.entries[0].logicalLength, 1024);
});

test("doc page column encoding round-trips display payloads with implicit indexes", () => {
  const fields = ["id", "title", "url", "featured"];
  const encoded = encodeDocPageColumns([
    { id: "a", index: 32, title: "Alpha", url: "/a", featured: true },
    { id: "b", index: 33, title: "Beta", url: "/b", featured: false }
  ], fields);
  assert.equal(DOC_PAGE_ENCODING, "rfdocpagecols-v1");
  assert.deepEqual(decodeDocPageColumns(encoded, fields, 32), [
    { id: "a", index: 32, title: "Alpha", url: "/a", featured: true },
    { id: "b", index: 33, title: "Beta", url: "/b", featured: false }
  ]);
});

test("marked RFPC numeric deltas are exact across nulls, raw floats, sign changes and independent E7 columns", () => {
  const marker = "zigzag-i32-e7-v1";
  const fields = ["lat", "lon", "n"];
  const rows = [
    { lat: 45.1234567, lon: -73.1234567, n: -2147483648 },
    { lat: 45.123456789, lon: 179.9999999, n: 2147483647 },
    {},
    { lat: -0, lon: 0, n: -0 },
    { lat: 45.1234568, lon: -73.1234568, n: -2147483647 }
  ];
  const bytes = encodeDocPageColumns(rows, fields, marker);
  assert.ok(bytes.length < encodeDocPageColumns(rows, fields).length);
  assert.deepEqual(decodeDocPageColumns(bytes, fields, 9, marker), rows.map((row, i) => ({ index: i + 9, ...row })));
  assert.throws(() => decodeDocPageColumns(bytes, fields), /value type 7/);
  assert.throws(() => decodeDocPageColumns(bytes, fields, 0, "unknown"), /Unsupported/);
});

test("RFPC numeric deltas reject truncated, oversized, noncanonical varints and predictor overflow", () => {
  const decode = (count, ...bytes) => decodeDocPageColumns(
    Uint8Array.of(82, 70, 80, 67, 1, count, 1, ...bytes), ["field"], 0, "zigzag-i32-e7-v1"
  );
  for (const bytes of [[], [128], [128, 0], [128, 128, 128, 128, 16], [128, 128, 128, 128, 128, 1]]) {
    assert.throws(() => decode(1, 7, ...bytes), /numeric delta/);
  }
  assert.throws(() => decode(2, 7, 254, 255, 255, 255, 15, 7, 2), /numeric delta/);
});
