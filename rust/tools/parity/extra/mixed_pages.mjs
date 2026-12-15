import { createHash } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { gzipSync } from "node:zlib";
import { buildDocPagePointerTable, encodeDocPageColumns, DOC_PAGE_DELTAS, DOC_PAGE_ENCODING } from "../../../../src/doc_pages.js";

// Short final pages on both sides of segment boundaries. Extra zero must
// survive and sparse ordinals may not be mistaken for document indexes.
export async function mixedPages(root, docs) {
  async function writePages(rows, fields, sizes, prefix) {
    const numeric = prefix === "page" ? DOC_PAGE_DELTAS : null;
    const parts = [];
    const entries = [];
    const segments = [];
    const packs_path = "docs/" + prefix + "-packs/";
    const pack = "mixed.bin.gz";
    let offset = 0;
    for (const [start, end, page_size] of sizes) {
      segments.push({ start, page_start: entries.length, page_size });
      for (let i = start; i < end; i += page_size) {
        const source = encodeDocPageColumns(rows.slice(i, Math.min(i + page_size, end)), fields, numeric);
        const bytes = gzipSync(source);
        const checksum = { value: createHash("sha256").update(bytes).digest("hex") };
        entries.push({ pack, offset, length: bytes.length, logicalLength: source.length, checksum });
        parts.push(bytes);
        offset += bytes.length;
      }
    }
    await mkdir(join(root, packs_path), { recursive: true });
    await writeFile(join(root, packs_path, pack), Buffer.concat(parts));
    const table = buildDocPagePointerTable(entries, new Map([[pack, 0]]));
    const file = "docs/" + prefix + "-pointers.bin";
    await writeFile(join(root, file), table.buffer);
    return {
      ...(numeric ? { numeric_deltas: numeric } : {}),
      fields, encoding: DOC_PAGE_ENCODING, packs_path, total: rows.length,
      page_size: segments[0].page_size, ...(segments.length > 1 ? { segments } : {}),
      pointers: { ...table.meta, file, pack_table: [pack] }
    };
  }
  const extra = [];
  const rows = docs.map(({ id, title }, i) => {
    const row = { id, title, lat: (455000000 + i) / 1e7, lon: (-735000000 - i) / 1e7 };
    if (i % 3) return row;
    const _extra = extra.length;
    extra.push({ details: { level: i }, ...(i % 2 ? {} : { geometry: { path: String(i) } }) });
    return { ...row, _extra };
  });
  return {
    pages: await writePages(rows, ["id", "title", "lat", "lon", "_extra"], [[0, 11, 8], [11, 30, 16], [30, rows.length, 32]], "page"),
    extras: await writePages(extra, ["details", "geometry"], [[0, extra.length, 32]], "extra")
  };
}
