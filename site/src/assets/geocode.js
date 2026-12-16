export async function example(client) {
  const { createSearch } = client ?? await import("/map/rangefind_wasm.mjs");
  const engine = await createSearch({ baseUrl: "https://osm.rangefind.dev/" });
  try {
    const maps = engine.osm.maps;
    const forward = await maps.geocode({
      address: "214 Rue Libersan, Sainte-Thérèse",
      maxResultCount: 5,
    });
    if (!forward.results?.length) return { status: forward.status, matches: 0 };
    const { location, formattedAddress } = forward.results[0];
    const reverse = await maps.reverseGeocode({
      location,
      radiusMeters: 3000,
      maxResultCount: 3,
    });
    return {
      status: forward.status,
      formattedAddress,
      location,
      nearby: reverse.results.map((place) => place.formattedAddress),
    };
  } finally {
    engine.close();
  }
}
