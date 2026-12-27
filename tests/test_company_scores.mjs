import assert from "node:assert/strict";
import { test } from "node:test";
import { readFileSync } from "node:fs";
import { CURRENT_SCORE_VERSION as version, currentCalls, currentNewsArchive, currentNewsMean } from "../apps/web/lib/company-scores.ts";
import { mergeCompanyNews } from "../apps/web/lib/company-news.ts";

const old = {
  title: "Same headline", ts: "2026-12-26T16:27:35Z", url: "https://example.org/a",
  s: -.45, probs: { pos: .05, neu: .45, neg: .5 }, sentiment_label: "negative"
};
const rich = { symbol: "ABC", articles: [old] };

test("Scores match the Python model contract", () => {
  const python = readFileSync(new URL("../src/market_sentiment/finbert.py", import.meta.url), "utf8");
  assert.equal(python.match(/^SCORE_VERSION = "([^"]+)"/m)?.[1], version);
});

test("Call readiness requires verified complete evidence", () => {
  const full = { status: "complete", complete_calls: 1, current_score_calls: 1 };
  assert.equal(currentCalls(version, full), 1);
  assert.equal(currentCalls(undefined, full), 0);
  assert.equal(currentCalls(version, { ...full, status: "partial" }), 0);
  for (const n of [undefined, "1", -1, 0, .1, 2]) {
    assert.equal(currentCalls(version, { ...full, current_score_calls: n }), 0);
  }
});

test("An outdated archive cannot mask the core score or remove the article", () => {
  const safe = currentNewsArchive(rich);
  const retained = mergeCompanyNews(safe, null).news[0];
  assert.equal(retained.s, null);
  assert.equal(retained.probs, undefined);
  assert.equal(retained.sentiment_label, undefined);
  assert.equal(retained.url, old.url);
  const merged = mergeCompanyNews(safe, { news: [{ ...old, s: .7, sentiment_label: "positive" }] });
  assert.equal(merged.total, 1);
  assert.equal(merged.news[0].s, .7);
  assert.equal(merged.news[0].sentiment_label, "positive");
  assert.equal(rich.articles[0].s, -.45);
});

test("The list uses only the issuer's verified archive, preserving real zeros", () => {
  assert.equal(currentNewsMean("ABC", rich), null);
  const records = { ...rich, articles: [old, ...[0, .8, false, 2, Infinity].map(s => ({ s, score_version: version }))] };
  assert.equal(currentNewsMean("ABC", records), .4);
  assert.equal(currentNewsMean("DEF", records), null);
  const valid = { ...old, s: 0, score_version: version };
  assert.equal(mergeCompanyNews(currentNewsArchive({ articles: [valid] }), null).news[0].s, 0);
});
