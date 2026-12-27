import type { SearchQueryParams, WasmSearchOptions } from "./wasm.js";

export type RangefindSearchPart =
  | "root"
  | "field"
  | "input"
  | "clear"
  | "panel"
  | "listbox"
  | "list"
  | "option"
  | "optionTitle"
  | "optionSnippet"
  | "optionUrl"
  | "empty"
  | "status"
  | "suggest"
  | "suggestItem"
  | "suggestText"
  | "suggestCount"
  | "mark";

export type RangefindSearchClassNames = Partial<Record<RangefindSearchPart, string>>;

export interface RangefindSearchOptions {
  /** Extra options forwarded to `createSearch()`. */
  create?: Partial<WasmSearchOptions>;
  /** Extra params merged into every `engine.search()` call. */
  search?: Partial<SearchQueryParams>;
  /** Async per-query transform (skipped during speculative suggestion prefetch). */
  transform?: (params: SearchQueryParams) => Promise<SearchQueryParams | void> | SearchQueryParams | void;
}

export interface RangefindSearchEventDetail {
  query: string;
  response: Record<string, any>;
}

export interface RangefindSelectEventDetail {
  result: Record<string, any>;
}

export interface RangefindErrorEventDetail {
  error: unknown;
}

export declare class RangefindSearchElement extends HTMLElement {
  static readonly observedAttributes: string[];
  classNames: RangefindSearchClassNames;
  searchOptions: RangefindSearchOptions;
}

declare global {
  interface HTMLElementTagNameMap {
    "rangefind-search": RangefindSearchElement;
  }
  interface HTMLElementEventMap {
    "rangefind:search": CustomEvent<RangefindSearchEventDetail>;
    "rangefind:select": CustomEvent<RangefindSelectEventDetail>;
    "rangefind:error": CustomEvent<RangefindErrorEventDetail>;
  }
}
