import { readFileSync } from "node:fs";

// Older copies of the migration page linked here. Keep the original Markdown
// useful for saved links and crawlers without duplicating the source guide.
export default class AutocompleteGuide {
  data() {
    return {
      permalink: "/google-maps-api-alternative/autocomplete.md",
      eleventyExcludeFromCollections: true,
    };
  }

  render() {
    const guide = new URL("../../docs/autocomplete.md", import.meta.url);
    return readFileSync(guide, "utf8").replace(
      /\]\(([\w-]+\.md)(?=[)#])/gu,
      "](https://github.com/xjodoin/rangefind/blob/main/docs/$1",
    );
  }
}
