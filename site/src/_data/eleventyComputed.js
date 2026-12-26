// Per-page JSON-LD structured data: WebSite on every page,
// SoftwareApplication on primary landing pages, TechArticle on docs pages.
const prefix = (process.env.PATH_PREFIX || "/").replace(/\/$/, "");

export default {
  jsonLd: data => {
    const origin = data.site.origin;
    const pageUrl = `${origin}${prefix}${data.page.url}`;
    const creator = { "@id": data.site.creator["@id"] };
    const graph = [
      data.site.creator,
      {
        "@type": "WebSite",
        "@id": `${origin}${prefix}/#website`,
        creator,
        name: "Rangefind",
        url: `${origin}${prefix}/`,
        description: data.site.description
      }
    ];
    if (data.page.url === "/" || data.page.url === "/google-maps-api-alternative/") {
      graph.push({
        "@type": "SoftwareApplication",
        name: "Rangefind",
        "@id": `${origin}${prefix}/#app`,
        url: `${origin}${prefix}/`,
        description: data.description || data.site.description,
        applicationCategory: "DeveloperApplication",
        operatingSystem: "Any",
        license: "https://opensource.org/license/mit/",
        isAccessibleForFree: true,
        offers: { "@type": "Offer", price: "0", priceCurrency: "USD" },
        author: creator,
        creator
      }, {
        "@type": "SoftwareSourceCode",
        "@id": data.site.repo + "#source",
        codeRepository: data.site.repo,
        name: "Rangefind",
        programmingLanguage: ["Rust", "JavaScript"],
        targetProduct: { "@id": `${origin}${prefix}/#app` },
        creator
      });
      if (data.page.url === "/google-maps-api-alternative/") {
        graph.push({
          "@type": "BreadcrumbList",
          itemListElement: [
            {
              "@type": "ListItem",
              position: 1,
              name: "Rangefind",
              item: `${origin}${prefix}/`
            },
            {
              "@type": "ListItem",
              position: 2,
              name: "Google Maps API alternative",
              item: pageUrl
            }
          ]
        });
      }
    } else if (data.page.url === "/about/") {
      graph.push({ "@type": "AboutPage", name: data.title, url: pageUrl, mainEntity: creator });
    } else if (data.example || data.page.url.startsWith("/docs/") || data.page.url === "/changelog/") {
      graph.push({
        "@type": "TechArticle",
        headline: data.title || "Rangefind documentation",
        description: data.description || data.site.description,
        url: pageUrl,
        isPartOf: { "@id": `${origin}${prefix}/#website` },
        author: creator
      });
    }
    return JSON.stringify({ "@context": "https://schema.org", "@graph": graph });
  }
};
