import assert from "node:assert/strict";
import test from "node:test";
import { extractHtml } from "../site/html_extract.js";

test("extracts title, headings, and body from main content", () => {
  const result = extractHtml(`<!doctype html>
    <html lang="en-US">
      <head><title>Site Title</title><meta name="description" content="A short blurb."></head>
      <body>
        <nav>Home About Contact</nav>
        <main>
          <h1>Primary Heading</h1>
          <h2>Second Heading</h2>
          <p>The quick brown fox jumps.</p>
        </main>
        <footer>Copyright notice</footer>
      </body>
    </html>`);
  assert.equal(result.skip, false);
  assert.equal(result.title, "Primary Heading");
  assert.equal(result.lang, "en");
  assert.equal(result.description, "A short blurb.");
  assert.equal(result.headings, "Primary Heading Second Heading");
  assert.equal(result.body, "Primary Heading Second Heading The quick brown fox jumps.");
});

test("title falls back to <title> when no h1 is present", () => {
  const result = extractHtml("<html><head><title>Only Title</title></head><body><main><p>text</p></main></body></html>");
  assert.equal(result.title, "Only Title");
});

test("data-rangefind-meta title wins over h1, og:title, and title", () => {
  const result = extractHtml(`<html><head><title>Tag Title</title>
    <meta property="og:title" content="OG Title"></head><body><main>
    <span data-rangefind-meta="title">Meta Title</span>
    <h1>H1 Title</h1></main></body></html>`);
  assert.equal(result.title, "Meta Title");
  assert.equal(result.ogTitle, "OG Title");
});

test("excludes script, style, textarea, noscript, template, nav, and aside subtrees", () => {
  const result = extractHtml(`<html><body>
    <nav>menu link</nav>
    <main>
      <p>Real content here.</p>
      <script>var secret = 'do not index';</script>
      <style>.x { color: red; }</style>
      <textarea><p>textarea secret</p></textarea>
      <noscript><p>noscript secret</p></noscript>
      <template><div><template>nested</template>template secret</div></template>
      <aside>sidebar junk</aside>
    </main>
  </body></html>`);
  assert.equal(result.body, "Real content here.");
  assert.doesNotMatch(result.body, /secret|menu|sidebar|color|nested/);
});

test("excludes header/footer chrome only when the region is the body fallback", () => {
  const result = extractHtml(`<html><body>
    <header>site header nav</header>
    <p>Page body content.</p>
    <footer>footer junk</footer>
  </body></html>`);
  assert.equal(result.body, "Page body content.");
  assert.doesNotMatch(result.body, /header|footer/);
});

test("indexes an in-article header and its h1 as the page title", () => {
  const result = extractHtml(`<html><body><main><article>
    <header><h1>Post Title</h1><time>2026</time></header>
    <p>Body words here.</p>
  </article></main></body></html>`);
  assert.equal(result.title, "Post Title");
  assert.match(result.headings, /Post Title/);
  assert.match(result.body, /Post Title/);
  assert.match(result.body, /Body words here\./);
});

test("raw-text modes handle angle brackets and comment openers safely", () => {
  const result = extractHtml(`<html><head><title>1 < 2 &amp; <!-- literal --></title></head><body><main>
    <p>Before</p>
    <script>const s = "<!--"; if (a < b && c > d) { x("<main>"); }</script>
    <style>/* <!-- */ .x > .y { content: "<article>"; }</style>
    <textarea><!-- <p>fake</p></textarea>
    <p>After</p>
  </main></body></html>`);
  assert.equal(result.title, "1 < 2 & <!-- literal -->");
  assert.equal(result.body, "Before After");
});

test("handles quoted > inside attributes without prematurely closing tags", () => {
  const result = extractHtml(`<html><body><main>
    <p title="1 > 0" data-expr='a > b && c > d'>Keep <strong>all</strong> text.</p>
    <a href="https://example.com/" title="go > now">link</a>
    <a href=https://example.org/>unquoted slash</a>
  </main></body></html>`);
  assert.equal(result.body, "Keep all text. link unquoted slash");
  assert.deepEqual(result.links, ["https://example.com/", "https://example.org/"]);
});

test("preserves inline tag continuity while inserting spaces at block boundaries", () => {
  const result = extractHtml(`<html><body><main>
    <p><strong>Rang</strong>efind</p>
    <p><code>create<span>Search</span></code></p>
    <p><code>foo</code>.</p>
    <p>Hello</p><p>World</p>
    <div>Alpha</div><div>Beta</div>
  </main></body></html>`);
  assert.equal(result.body, "Rangefind createSearch foo. Hello World Alpha Beta");
});

test("hasExplicitBody and region detection ignore comments, scripts, styles, and text", () => {
  const fromComments = extractHtml(`<html><body>
    <!-- <main> --><header>Chrome header</header>
    <script>const html = '<div data-rangefind-body>fake</div><main>nope</main>';</script>
    <style>/* data-rangefind-body */</style>
    <p title="data-rangefind-body">Visible body fallback.</p>
    <footer>Chrome footer</footer>
  </body></html>`);
  assert.equal(fromComments.body, "Visible body fallback.");

  const hiddenExplicit = extractHtml(`<html><body>
    <div hidden data-rangefind-body><p>Hidden explicit</p></div>
    <main><p>Real main.</p></main>
  </body></html>`);
  assert.equal(hiddenExplicit.body, "Real main.");
});

test("strips svg, math, iframe, canvas, aria-hidden, inert, hidden, and display:none subtrees", () => {
  const result = extractHtml(`<html><body><main>
    <p>Visible start.</p>
    <svg viewBox="0 0 10 10"><title>SVG icon</title><text>SVG label</text></svg>
    <math><mi>x</mi><mo>+</mo><mn>1</mn></math>
    <iframe>Fallback frame text</iframe>
    <canvas>Canvas fallback text</canvas>
    <div aria-hidden="true"><span>Screen reader hidden</span></div>
    <div aria-hidden="false"><span>Accessible text</span></div>
    <section inert><p>Inert text</p></section>
    <div data-rangefind-ignore><p>Ignored text.</p></div>
    <p hidden>Hidden text.</p>
    <p style="color: red; display: none !important;">Styled hidden.</p>
    <p style="display:none">Compact hidden.</p>
    <p style="display: block">Visible end.</p>
  </main></body></html>`);
  assert.equal(result.body, "Visible start. Accessible text Visible end.");
  assert.equal(result.title, "");
});

test("page-level data-rangefind-ignore skips the whole document", () => {
  assert.deepEqual(extractHtml(`<html data-rangefind-ignore><body><main><p>x</p></main></body></html>`), { skip: true });
  assert.deepEqual(extractHtml(`<html><body data-rangefind-ignore><main><p>x</p></main></body></html>`), { skip: true });
});

test("data-rangefind-body scopes indexing to marked elements only", () => {
  const result = extractHtml(`<html><body>
    <main><p>Main region text.</p></main>
    <div data-rangefind-body><p>Indexed region A.</p></div>
    <div>Not indexed.</div>
    <section data-rangefind-body>Indexed region B.</section>
  </body></html>`);
  assert.equal(result.body, "Indexed region A. Indexed region B.");
});

test("prefers article when there is no main", () => {
  const result = extractHtml(`<html><body>
    <div>chrome</div>
    <article><p>Article body.</p></article>
  </body></html>`);
  assert.equal(result.body, "Article body.");
});

test("collects meta (text and attribute forms), filters, and sorts", () => {
  const result = extractHtml(`<html><body><main>
    <span data-rangefind-meta="author">Ada Lovelace</span>
    <time data-rangefind-meta="date:datetime" datetime="2024-05-01">May 1</time>
    <span data-rangefind-filter="tag">alpha</span>
    <span data-rangefind-filter="tag">beta</span>
    <span data-rangefind-filter="section">Guides</span>
    <span data-rangefind-sort="rank">42</span>
    <p>body</p>
  </main></body></html>`);
  assert.deepEqual(result.meta, { author: "Ada Lovelace", date: "2024-05-01" });
  assert.deepEqual(result.filters, { tag: ["alpha", "beta"], section: ["Guides"] });
  assert.deepEqual(result.sorts, { rank: "42" });
});

test("reduces BCP47 lang tags to the primary subtag", () => {
  assert.equal(extractHtml(`<html lang="fr-CA"><body><main>bonjour</main></body></html>`).lang, "fr");
  assert.equal(extractHtml(`<html lang="PT-BR"><body><main>ola</main></body></html>`).lang, "pt");
});

test("decodes full HTML5 named and numeric entities across European languages and symbols", () => {
  const result = extractHtml(`<html><body><main>
    <p>Tom &amp; Jerry &lt;3 &#39;quotes&#39; &#x2764; caf&eacute;&nbsp;au lait</p>
    <p>&ecirc;&ocirc;&icirc;&ucirc;&acirc; &euml;&iuml;&ouml;&uuml;&auml; &ntilde; &oelig;&aelig;&szlig;</p>
    <p>&Eacute;&Egrave;&Agrave;&Ccedil; &euro;&pound; 2&times;3&minus;1 20&deg;C &larr; &rarr;</p>
    <p>con&shy;nec&shy;tion</p>
  </main></body></html>`);
  assert.equal(
    result.body,
    "Tom & Jerry <3 'quotes' ❤ café au lait êôîûâ ëïöüä ñ œæß ÉÈÀÇ €£ 2×3−1 20°C ← → connection"
  );
});

test("extracts h1-h6 sections with #id anchors and separates code blocks from prose", () => {
  const result = extractHtml(`<html><body><main>
    <h1 id="top">Guide</h1>
    <p>Intro prose.</p>
    <section id="setup">
      <h2>Setup</h2>
      <p>Install it.</p>
      <pre><code><span class="tok">npm</span> install rangefind\nconst ok = true;</code></pre>
      <p>After code.</p>
    </section>
    <h3 id="deep">Deep</h3>
    <h4 id="h4">Four</h4>
    <h5 id="h5">Five</h5>
    <h6 id="h6">Six</h6>
    <p>Tail text.</p>
  </main></body></html>`);
  assert.equal(result.headings, "Guide Setup Deep Four Five Six");
  assert.deepEqual(result.codeBlocks, ["npm install rangefind\nconst ok = true;"]);
  assert.equal(result.body, "Guide Intro prose. Setup Install it. After code. Deep Four Five Six Tail text.");
  assert.deepEqual(result.sections, [
    { id: "top", heading: "Guide", level: 1, text: "Intro prose." },
    { id: "setup", heading: "Setup", level: 2, text: "Install it. After code." },
    { id: "deep", heading: "Deep", level: 3, text: "" },
    { id: "h4", heading: "Four", level: 4, text: "" },
    { id: "h5", heading: "Five", level: 5, text: "" },
    { id: "h6", heading: "Six", level: 6, text: "Tail text." }
  ]);
});

test("extracts og:title, keywords, article:tag, and canonical link", () => {
  const result = extractHtml(`<html><head>
    <title>Fallback Title</title>
    <meta property="og:title" content="Social Title">
    <meta name="keywords" content="search, Rust, WebAssembly, rust">
    <meta property="article:tag" content="Static Sites">
    <meta property="article:tag" content="BM25F">
    <meta property="article:tag" content="static sites">
    <link rel="canonical" href="https://rangefind.dev/docs/">
  </head><body><main><p>Body text.</p></main></body></html>`);
  assert.equal(result.ogTitle, "Social Title");
  assert.equal(result.title, "Social Title");
  assert.deepEqual(result.keywords, ["search", "Rust", "WebAssembly"]);
  assert.deepEqual(result.tags, ["Static Sites", "BM25F"]);
  assert.equal(result.canonical, "https://rangefind.dev/docs/");
});

test("tolerates unclosed tags and messy markup", () => {
  const result = extractHtml(`<html><body><main>
    <p>First paragraph
    <p>Second paragraph
    <ul><li>one<li>two<li>three</ul>
    <img src="x.png">
    <br>
    <p>a < b is math, not a tag</p>
  </main></body></html>`);
  assert.match(result.body, /First paragraph/);
  assert.match(result.body, /Second paragraph/);
  assert.match(result.body, /one two three/);
  assert.match(result.body, /a < b is math/);
});

test("handles documents with no body tag without leaking head text", () => {
  const result = extractHtml(`<head><title>Frag</title></head><p>Fragment body.</p>`);
  assert.equal(result.title, "Frag");
  assert.equal(result.body, "Fragment body.");
});

test("strips HTML comments before extraction", () => {
  const result = extractHtml(`<html><body><main><p>Visible</p><!-- <p>Commented</p> --></main></body></html>`);
  assert.equal(result.body, "Visible");
});

test("collects hrefs of links inside the indexed region", () => {
  const result = extractHtml(`<html><body><main>
    <p>See the <a href="/guide/">guide</a> and the <a href="intro.html">intro</a>.</p>
    <a href="https://example.com">external</a>
  </main></body></html>`);
  assert.deepEqual(result.links, ["/guide/", "intro.html", "https://example.com"]);
});

test("excludes links in nav/aside/footer chrome from the link set", () => {
  const result = extractHtml(`<html><body>
    <nav><a href="/menu/">menu</a></nav>
    <main><p>Body <a href="/real/">real</a>.</p></main>
    <footer><a href="/legal/">legal</a></footer>
  </body></html>`);
  assert.deepEqual(result.links, ["/real/"]);
});

test("ignores links marked with data-rangefind-ignore", () => {
  const result = extractHtml(`<html><body><main>
    <a href="/kept/">kept</a>
    <a href="/skip/" data-rangefind-ignore>skip</a>
  </main></body></html>`);
  assert.deepEqual(result.links, ["/kept/"]);
});

test("image captions filter noisy filenames while keeping meaningful decoded words", () => {
  const page = extractHtml(`<body><img src="/outside.jpg">
    <main><img src="https://cdn.example/private/Blue.path.path.caf%C3%A9.png?token=secret#fragment"
               alt="Blue &amp; green" title="Trail map">
      <img src="/IMG_20260101_123456.jpg" alt="Sunset">
      <img src="/IMG_0042.png">
      <img src="/DSC_0099.jpg">
      <img src="/d41d8cd98f00b204e9800998ecf8427e.webp">
      <img src="/550e8400-e29b-41d4-a716-446655440000.png">
      <img src="/banner-3f9a1c8b2d.png">
      <img hidden src="/hidden.svg" alt="Invisible"><img data-rangefind-ignore title="Skip">
      <div hidden><img alt="Secret"></div><img src="data:image/jpeg;base64,abcdef" alt="Inline">
      <img src="bad%zz.jpg" alt="Usable"></main></body>`);
  assert.equal(page.body, "Blue & green Trail map path café Sunset banner Inline Usable");
});

test("handles 100k nested and sibling nodes without stack overflow or quadratic slowdown", () => {
  const depth = 50000;
  const nested = `<html><body><main>${"<div>".repeat(depth)}<p>Deep needle</p>${"</div>".repeat(depth)}</main></body></html>`;
  const startNested = performance.now();
  const resNested = extractHtml(nested);
  assert.equal(resNested.body, "Deep needle");
  assert.ok(performance.now() - startNested < 5000, "50k nested divs took too long");

  const siblings = `<html><body><main>${"<span>a</span>".repeat(100000)}</main></body></html>`;
  const startSib = performance.now();
  const resSib = extractHtml(siblings);
  assert.equal(resSib.body.length, 100000);
  assert.ok(performance.now() - startSib < 5000, "100k sibling nodes took too long");
});
