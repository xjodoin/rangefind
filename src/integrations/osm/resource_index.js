// Portable prefix index. Each partition represents a single resource type.
// Postings only store three characters per token. Check longer prefixes against
// the normalized document before ranking, including any short query terms.
export function normalizeResource(value) {
  return value.normalize("NFKD").replace(/\p{M}/gu, "").toLowerCase()
    .replace(/[^a-z0-9]+/g, " ").trim();
}

export function buildResourceIndex(type, resources) {
  if (typeof type !== "string" || !type.trim() || !Array.isArray(resources)) {
    throw new TypeError("Expected a resource type and an array of resources");
  }
  const postings = Object.create(null);
  const ids = new Set();
  const rows = resources.map(({ id, name, lat, lon, details, aliases = [] }, i) => {
    if (typeof id !== "string" || !id.trim() || ids.has(id)
        || typeof name !== "string" || !name.trim()
        || !details || typeof details !== "object" || Array.isArray(details)
        || !Array.isArray(aliases) || !Number.isFinite(lat) || !Number.isFinite(lon)
        || Math.abs(lat) > 90 || Math.abs(lon) > 180) throw Error("Invalid resource");
    ids.add(id);
    const key = normalizeResource(name);
    const words = normalizeResource([key, ...aliases, details.address].join(" "));
    for (const prefix of new Set(words.split(" ").map(word => word.slice(0, 3)))) {
      if (prefix.length === 3) (postings[prefix] ??= []).push(i);
    }
    return { id, name, lat, lon, details, key, words: " " + words };
  });
  return { version: 1, type, rows, postings };
}

export function searchResourceIndex(index, input, { lat, lon, limit = 10 } = {}) {
  if (index?.version !== 1 || !Array.isArray(index.rows) || !index.postings) {
    throw Error("Unsupported resource index");
  }
  if (!Number.isSafeInteger(limit) || limit < 0) throw new RangeError("Invalid result limit");
  if ((lat != null || lon != null) && (!Number.isFinite(lat) || !Number.isFinite(lon)
      || Math.abs(lat) > 90 || Math.abs(lon) > 180)) throw new RangeError("Invalid coordinates");
  const key = normalizeResource(input);
  if (key.length < 3) return [];
  const tokens = key.split(" ");
  const lists = tokens.filter(t => t.length >= 3).map(t => index.postings[t.slice(0, 3)] || []);
  const ids = lists.sort((a, b) => a.length - b.length)[0] ?? index.rows.keys();
  const results = [];
  for (const i of ids) {
    const row = index.rows[i];
    if (!tokens.every(t => row.words.includes(" " + t))) continue;
    const distance = lat == null ? 0 : Math.hypot(row.lat - lat,
      (row.lon - lon) * Math.cos(lat * Math.PI / 180));
    const rank = row.key === key ? 0 : row.key.startsWith(key) ? 1 : 2;
    const score = distance * 111000 + rank * 120 + (row.details.address ? 0 : 250);
    results.push({ row, distance, score });
  }
  results.sort((a, b) => a.score - b.score || a.distance - b.distance);
  return results.slice(0, limit).map(result => result.row);
}
