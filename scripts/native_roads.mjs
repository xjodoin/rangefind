import { existsSync, renameSync, rmSync, statSync } from "node:fs";
import { randomUUID } from "node:crypto";
import { nativeIndexer } from "../src/native_indexer.js";
import { scanPbf } from "./osm_pbf.mjs";

function identity(path) {
  const { dev, ino, size, mtimeNs, ctimeNs } = statSync(path, { bigint: true });
  return [dev, ino, size, mtimeNs, ctimeNs].join("-");
}

// The caller supplies a private scratch prefix shared by the regional
// profile workers. A changed input or interrupted write cannot reuse it.
export function roadScanner(pbf, prefix, log) {
  if (!nativeIndexer || !prefix) return scanPbf;
  const key = identity(pbf);
  const file = `${prefix}.v1-${key}`;
  if (!existsSync(file)) {
    const partial = file + "." + randomUUID();
    try {
      nativeIndexer.prepareRoads(pbf, partial);
      if (identity(pbf) !== key) throw Error("PBF changed during road extraction");
      renameSync(partial, file);
      log(`Rust: prepared road cache (${statSync(file).size} bytes)`);
    } finally {
      rmSync(partial, { force: true });
    }
  }
  return (_, handlers) => {
    const reader = new nativeIndexer.RoadReader(file, Boolean(handlers.onNode));
    for (let b; (b = reader.nextFrame());) replay(b, handlers);
  };
}

const memberTypes = ["node", "way", "relation"];
function replay(b, { onNode, onWay, onRelation }) {
  let offset = 0;
  function id() { const n = b.readDoubleLE(offset); offset += 8; return n; }
  function coord() { const n = b.readBigInt64LE(offset); offset += 8; return Number(n) * 1e-9; }
  function count() { const n = b.readUInt32LE(offset); offset += 4; return n; }
  function text() {
    const start = offset + 4;
    const len = count();
    offset += len;
    if (offset > b.length) throw Error("Truncated road string");
    return b.toString("utf8", start, offset);
  }
  function tags(nullable) {
    const length = count();
    if (nullable && !length) return null;
    const values = new Map();
    for (let i = 0; i < length; i++) values.set(text(), text());
    return values;
  }
  while (offset < b.length) {
    if (onNode) {
      onNode(id(), coord(), coord(), tags(true));
      continue;
    }
    const type = b[offset++];
    const key = id();
    const attrs = tags(false);
    const length = count();
    if (length > (b.length - offset) / 8) throw Error("Truncated road references");
    if (type === 1) {
      const refs = new Array(length);
      for (let i = 0; i < length; i++) refs[i] = id();
      onWay(key, refs, attrs);
    } else if (type === 2) {
      const members = new Array(length);
      for (let i = 0; i < length; i++) {
        members[i] = { type: memberTypes[b[offset++]], ref: id(), role: text() };
      }
      onRelation(key, members, attrs);
    } else throw Error("Invalid road record type");
  }
}
