// Isolate analytics from map URLs, inputs, coordinates and the search DOM.
if (location.origin === "https://rangefind.dev") {
  const demo = location.pathname === "/map/" ? "map" : "basic";
  const frame = document.createElement("iframe");
  frame.hidden = true;
  frame.title = "Demo usage metrics";
  frame.referrerPolicy = "no-referrer";
  // GA cannot send from an opaque origin. Keep it on the other origin
  // so it still cannot read the demo document or the user's search.
  const metricsOrigin = "https://osm.rangefind.dev";
  frame.sandbox = "allow-scripts allow-same-origin";
  frame.src = metricsOrigin + "/demo-events.html#" + demo;
  const ready = new Promise((resolve) =>
    frame.addEventListener("load", resolve, { once: true }),
  );
  document.addEventListener(
    "demo-success",
    async () => {
      await ready;
      frame.contentWindow.postMessage("demo_success", metricsOrigin);
    },
    { once: true },
  );
  document.body.append(frame);
}
