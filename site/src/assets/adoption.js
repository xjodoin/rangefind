// Only fixed event names and destination categories leave the page.
document.addEventListener("click", (event) => {
  const link = event.target.closest("a[href]");
  if (!link) return;
  const { hostname, pathname, origin } = new URL(link.href);
  if (hostname === "xavierjodoin.com") {
    gtag("event", "creator_click", { destination: pathname === "/" ? "profile" : pathname.startsWith("/projects/") ? "project" : "service" });
  } else if (origin === location.origin && ["/map/", "/basic/"].includes(pathname)) {
    gtag("event", "demo_open", { demo: pathname.slice(1, -1) });
  } else if (
    hostname === "github.com" &&
    pathname.startsWith("/xjodoin/rangefind")
  ) {
    gtag("event", "github_click");
  } else if (
    hostname === "www.npmjs.com" &&
    pathname.startsWith("/package/rangefind")
  ) {
    gtag("event", "npm_click");
  }
});
document.addEventListener("demo-success", () => gtag("event", "demo_success"), {
  once: true,
});
