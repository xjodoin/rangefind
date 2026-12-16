---
compatibility: 1.x
title: Node runtime
lede: Use the Rust WebAssembly engine with local files or a remote index.
description: Open Rangefind indexes from Node with createNodeSearch.
order: 9
---

```js
import { createNodeSearch } from "rangefind/node";
const engine = await createNodeSearch({ baseUrl: "./index" });
try {
  console.log(await engine.search({ q: "static search", size: 5 }));
  console.log(await engine.stats());
} finally {
  engine.close();
}
```

Pass an HTTP directory URL to use the network. Version 1.0 uses a per-engine memory cache. To provide a persistent cache, pass a custom transport. See the [migration guide](https://github.com/xjodoin/rangefind/blob/v1.0.0/MIGRATION.md).
