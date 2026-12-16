export async function example(client) {
  const { openRouteGraphUrl } = client ?? await import("/map/route.browser.js");
  const roads = await openRouteGraphUrl(
    "https://osm.rangefind.dev/routes/car/monaco/",
  );
  const points = [
    { lat: 43.7338, lon: 7.4216 },
    { lat: 43.7396, lon: 7.4273 },
    { lat: 43.7308, lon: 7.4194 },
  ];
  const { seconds } = await roads.matrix({ points });
  return seconds;
}
