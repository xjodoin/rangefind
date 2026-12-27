// Semantic hybrid search for the homepage showcase — progressive enhancement
// over the always-working lexical search.
//
// The index carries a 384-dim MiniLM embedding per page (built by the
// eleventy.after hook in eleventy.config.js). This module lazily loads the same
// model in the browser via @huggingface/transformers 4.x (matching
// site/package.json), embeds the query, and installs a params transform on each
// <rangefind-search> so results fuse the text and vector lanes (reciprocal-rank
// fusion).
//
// Pages without `.hero__demo` skip initialization completely so docs pages do
// zero extra work.

const TRANSFORMERS_CDN = "https://cdn.jsdelivr.net/npm/@huggingface/transformers@4.2.0";
const MODEL_ID = "Xenova/all-MiniLM-L6-v2";

let embedderPromise = null;
let ready = false;

function setSemanticState(box, state) {
  if (!box) return;
  if (state) {
    box.dataset.semantic = state;
  } else {
    delete box.dataset.semantic;
  }
  if (state === "loading") {
    box.setAttribute("aria-busy", "true");
  } else {
    box.removeAttribute("aria-busy");
  }
}

function loadEmbedder(indicatorBox) {
  if (!embedderPromise) {
    if (!ready) setSemanticState(indicatorBox, "loading");
    embedderPromise = (async () => {
      const { pipeline } = await import(TRANSFORMERS_CDN);
      return pipeline("feature-extraction", MODEL_ID, { dtype: "q8" });
    })();
    embedderPromise.then(
      () => {
        ready = true;
        if (indicatorBox?.dataset.semantic === "loading") setSemanticState(indicatorBox, "on");
      },
      () => {
        embedderPromise = null;
        if (indicatorBox?.dataset.semantic === "loading") setSemanticState(indicatorBox, "");
      }
    );
  }
  return embedderPromise;
}

async function embed(q, indicatorBox) {
  const extractor = await loadEmbedder(indicatorBox);
  const output = await extractor(q, { pooling: "mean", normalize: true });
  const vector = Array.from(output.data);
  output.dispose?.();
  ready = true;
  return vector;
}

function transformFor(box, { wait }) {
  return async params => {
    if (!params.q) return params;
    try {
      // The hero box waits for the model (it is the showcase); other boxes
      // use it only once it's already warm, so they never stall.
      if (!wait && !ready) return params;
      if (!ready) setSemanticState(box, "loading");
      params.vector = await embed(params.q, box);
      setSemanticState(box, "on");
    } catch {
      // Model unavailable (offline, blocked CDN): lexical results stand.
      if (box.dataset.semantic === "loading") setSemanticState(box, "");
    }
    return params;
  };
}

const hero = document.querySelector(".hero__demo rangefind-search");
if (hero) {
  customElements.whenDefined("rangefind-search").then(() => {
    for (const box of document.querySelectorAll("rangefind-search")) {
      const isHero = box === hero;
      box.searchOptions = { ...box.searchOptions, transform: transformFor(box, { wait: isHero }) };
    }
    // Warm the model on clear intent and show immediate loading state.
    hero.addEventListener("focusin", () => { loadEmbedder(hero); }, { once: true });
  });
}
