// Isolate analytics from map URLs, inputs, coordinates and the search DOM.
if (location.origin === "https://rangefind.dev") {
  const demo = location.pathname === "/map/" ? "map" : "basic";
  const frame = document.createElement("iframe");
  frame.hidden = true;
  frame.title = "Demo usage metrics";
  frame.referrerPolicy = "no-referrer";
  frame.sandbox = "allow-scripts";
  frame.src = "/demo-events.html#" + demo;
  const ready = new Promise((resolve) =>
    frame.addEventListener("load", resolve, { once: true }),
  );
  document.addEventListener(
    "demo-success",
    async () => {
      await ready;
      frame.contentWindow.postMessage("demo_success", "*");
    },
    { once: true },
  );
  document.body.append(frame);
}
