// Stream GeoNames allCountries.txt (postal codes) from stdin. Retain just
// one coarse coordinate per name, discarding names shared by distant places.
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fold } from "../src/integrations/osm/category_lexicon.js";
import { localityPage } from "../examples/osm-geo/public/locality_hints.js";

const output = process.argv[2];
if (!output) throw new Error("Expected an output directory");
const points = new Map();
for await (const line of createInterface({ input: process.stdin, crlfDelay: Infinity })) {
  const fields = line.split("\t");
  const name = fold(fields[2]);
  if (name.length < 4 || name.split(" ").length > 4 || /\d/u.test(name) || !fields[9] || !fields[10]) continue;
  const lat = Number(fields[9]);
  const lon = Number(fields[10]);
  if (!(Math.abs(lat) <= 90 && Math.abs(lon) <= 180)) continue;
  const previous = points.get(name);
  if (previous === undefined) points.set(name, [Number(lat.toFixed(3)), Number(lon.toFixed(3))]);
  else if (previous && (Math.abs(previous[0] - lat) > 0.2 || Math.abs(previous[1] - lon) > 0.2)) points.set(name, null);
}
const pages = new Map();
for (const [name, point] of points) {
  if (!point) continue;
  const file = localityPage(name);
  if (!pages.has(file)) pages.set(file, Object.create(null));
  pages.get(file)[name] = point;
}
if (!pages.size) throw new Error("No locality coordinates in postal input");
await mkdir(output, { recursive: true });
for (const [file, page] of pages) await writeFile(join(output, file), JSON.stringify(page));
console.log("Built %d locality hint pages", pages.size);
