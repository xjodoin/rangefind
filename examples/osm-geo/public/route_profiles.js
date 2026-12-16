// Only retain the small discovery fields. Portal tables are for federated
// routing, while the map computes each itinerary on one regional graph.
export const modes = {
  car: { name: "Driving", trip: "drive", speed: 12 },
  bike: { name: "Cycling", trip: "ride", speed: 4.2 },
  foot: { name: "Walking", trip: "walk", speed: 1.4 }
};

export function regionalGraphs(catalog) {
  return (catalog.indexes || [])
    .filter(({ profile, base, bbox }) => Object.hasOwn(modes, profile) && base
      && Array.isArray(bbox) && bbox.length === 4 && bbox.every(Number.isFinite)
      && bbox[0] <= bbox[2])
    .map(({ region, profile, base, bbox }) => ({ region, profile, base, bbox }));
}

// Prefer exact bounds to the margin at region seams, then smaller graphs.
// The margin is only for discovery. Each point must still snap within 250m.
export function candidatesFor(indexes, profile, points) {
  const covers = (bounds, pad) => points.every(({ lat, lon }) =>
    lat >= bounds[0] - pad && lat <= bounds[2] + pad &&
    (bounds[1] <= bounds[3]
      ? lon >= bounds[1] - pad && lon <= bounds[3] + pad
      : lon >= bounds[1] - pad || lon <= bounds[3] + pad));
  const area = ([s, w, n, e]) => (n - s) * (e >= w ? e - w : 360 + e - w);
  return indexes.filter(index => index.profile === profile && covers(index.bbox, 0.12))
    .sort((a, b) => Number(covers(b.bbox, 0)) - Number(covers(a.bbox, 0))
      || area(a.bbox) - area(b.bbox));
}

// Two stops can arrive while the same root is still downloading. Share that
// read, without pinning every mode's decoded cells in the browser afterwards.
export function graphLoader(open) {
  const pending = new Map();
  return async index => {
    if (!pending.has(index)) {
      pending.set(index, Promise.resolve().then(() => open(index)).then(engine => {
        if (engine.root.profile !== index.profile) throw new Error("Unexpected routing profile");
        return engine;
      }).finally(() => pending.delete(index)));
    }
    return pending.get(index);
  };
}
