// Optional synchronous Node-API kernels for offline builders only. Fail
// explicitly if a configured library cannot load, never change engines
// midway through a region.
import { gzipSync } from "node:zlib";
import { createRequire } from "node:module";
import { isAbsolute } from "node:path";

const path = process.env.RANGEFIND_NATIVE_INDEXER;
if (path && !isAbsolute(path)) throw Error("RANGEFIND_NATIVE_INDEXER must be absolute");
export const nativeIndexer = path ? createRequire(import.meta.url)(path) : null;

// Keep explicit non-default compression settings on the portable encoder.
export function indexGzip(bytes, options) {
  if (!nativeIndexer || options?.level !== 6) return gzipSync(bytes, options);
  return nativeIndexer.compressMember(typeof bytes === "string" ? Buffer.from(bytes) : bytes);
}
