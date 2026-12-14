// Small, population-ordered subset of a regional index. Match the original
// names before expanding a text query across the full address/POI shards.
const normalize = value => value.normalize("NFD").replace(/\p{M}/gu, "")
  .toLowerCase().replace(/[^\p{L}\p{N}]+/gu, " ").trim();

export function createOsmPlaceIndex({ version, rows }, aliases = {}) {
  if (version !== 1 || !Array.isArray(rows)) throw Error("Unsupported place index");
  const regions = new Map();
  const localities = new Map();
  const places = rows.map(([id, name, shard, lat, lon, type, population, city]) => {
    const key = normalize(name);
    regions.set(normalize(shard), shard);
    if (type !== "hospital") {
      if (!localities.has(key)) localities.set(key, new Set());
      localities.get(key).add(shard);
    }
    return { id, name, shard, lat, lon, type, population, city, key };
  });
  for (const [alias, shard] of Object.entries(aliases)) regions.set(normalize(alias), shard);

  return function lookup(input, size = 5) {
    const [term, ...qualifiers] = input.split(",").map(normalize).filter(Boolean);
    if (!term) return { results: [], shards: [] };
    const region = regions.get(qualifiers.at(-1));
    if (region) qualifiers.pop();
    const city = qualifiers.at(-1);
    const shards = region ? [region] : [...(localities.get(city) || [])];
    if (/^\d/.test(term) || qualifiers.length > 1) return { results: [], shards };
    const hospital = /\b(hopital|hospital|chu)\b/.test(term);
    const words = term.split(" ").filter(word => !["hospital", "hopital", "chu"].includes(word));
    const ranked = [];
    for (const place of places) {
      if (shards.length && !shards.includes(place.shard)) continue;
      if (city && normalize(place.city || "") !== city) continue;
      if (hospital && place.type !== "hospital") continue;
      const rank = place.key === term ? 0 : place.key.startsWith(term) ? 1 :
        hospital && words.length && words.every(word => place.key.includes(word)) ? 2 : -1;
      if (rank >= 0) ranked.push({ place, rank });
    }
    ranked.sort((a, b) => a.rank - b.rank || b.place.population - a.place.population);
    return { results: ranked.slice(0, size).map(({ place }) => place), shards };
  };
}

export async function openOsmPlaceIndex(url, aliases) {
  const response = await fetch(url, { credentials: "omit", referrerPolicy: "no-referrer" });
  if (!response.ok) throw Error("Place index unavailable");
  return createOsmPlaceIndex(await response.json(), aliases);
}
