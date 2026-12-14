// Legacy roots lack a global autocomplete directory. Look up one small
// static page by hash, then compare the entire folded name inside it.
export function localityPage(name) {
  let hash = 2166136261;
  for (let i = 0; i < name.length; i++) hash = Math.imul(hash ^ name.charCodeAt(i), 16777619);
  return (hash >>> 22).toString(16) + ".json";
}

export function localityShardHint(shards, load = file => fetch(new URL("./locality-hints/" + file, import.meta.url))) {
  return async name => {
    if (name.length < 4) return null;
    const response = await load(localityPage(name));
    if (!response.ok) return null;
    const page = await response.json();
    const point = Object.hasOwn(page, name) && page[name];
    if (!Array.isArray(point) || point.length !== 2 || !point.every(Number.isFinite)) return null;
    const [lat, lon] = point;
    // Country boxes can enclose smaller regions. Only the actual OSM
    // suggestion in the selected shard can confirm a name.
    let best = null;
    let area = Infinity;
    for (const shard of shards) {
      if (!Array.isArray(shard.bbox)) continue;
      const [south, west, north, east] = shard.bbox;
      if (lat < south || lat > north || lon < west || lon > east) continue;
      const size = (north - south) * (east - west);
      if (size < area) {
        area = size;
        best = shard.id;
      }
    }
    return best;
  };
}
