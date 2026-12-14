import type { EarningsArtifact } from "../app/earnings/[symbol]/EarningsIntelligenceClient";
import type { SeriesIn } from "../app/ticker/[symbol]/TickerClientV2";
import { mergeCompanyNews } from "./company-news";
import { loadJson } from "./paths";

export type CompanySources = { core: boolean; rich: boolean; history: boolean; earnings: "current" | "legacy" | "none" };

const strArr = (v: unknown): string[] => (Array.isArray(v) ? v.map((x) => String(x ?? "")) : []);
const numArr = (v: unknown): number[] => Array.isArray(v) ? v.map((x) => {
  if (x === null || x === undefined || x === "") return Number.NaN;
  const n = Number(x);
  return Number.isFinite(n) ? n : Number.NaN;
}) : [];
const boolArr = (value: unknown, length: number): boolean[] | null => Array.isArray(value)
  ? Array.from({ length }, (_, index) => value[index] === true || value[index] === 1 || value[index] === "1" || value[index] === "true")
  : null;

function buildSeries(obj: any): SeriesIn | null {
  const date = strArr(obj?.date ?? obj?.dates);
  const price = numArr(obj?.price ?? obj?.close ?? obj?.Close);
  if (!date.length || !price.length) return null;
  const n = Math.min(date.length, price.length);
  const sourceSentiment = numArr(obj?.S ?? obj?.sentiment);
  const observed = boolArr(obj?.sentiment_observed, n);
  const sentiment = Array.from({ length: n }, (_, index) => {
    const value = sourceSentiment[index];
    if (!Number.isFinite(value)) return Number.NaN;
    if (observed && !observed[index]) return Number.NaN;
    return value;
  });
  return { date: date.slice(0, n), price: price.slice(0, n), sentiment };
}

function legacyEarnings(symbol: string, raw: any): EarningsArtifact {
  const docs = Array.isArray(raw) ? raw : Array.isArray(raw?.docs) ? raw.docs : [];
  return {
    schema_version: 1,
    symbol,
    earnings_history: [],
    calls: [],
    call_links: [],
    filing_fallback: docs.map((doc: any) => ({
      ts: String(doc?.ts ?? ""),
      title: String(doc?.title ?? ""),
      url: String(doc?.url ?? ""),
      source: String(doc?.source ?? "Legacy earnings source"),
      document_type: "legacy",
    })),
  };
}


export function resolveCompanyDetail(symbol: string, core: any, rich: any, extendedHistory: any, currentEarnings: EarningsArtifact | null, legacy: any) {
  const { news, total: newsTotal, latestArticleAt } = mergeCompanyNews(rich, core);
  const extendedSeries = extendedHistory ? buildSeries(extendedHistory) : null;
  const coreSeries = core ? buildSeries(core) : null;
  const series = extendedSeries && extendedSeries.date.length > 0 ? extendedSeries : coreSeries;
  const earnings = currentEarnings ?? (legacy ? legacyEarnings(symbol, legacy) : { schema_version: 8, symbol, earnings_history: [], calls: [], call_links: [], filing_fallback: [] });
  return { news, newsTotal, latestArticleAt, series, earnings };
}

// Only request files that were present in the validated static snapshot. An
// unexpected network/JSON failure must be displayed, not converted to no news.
export async function loadCompanyDetail(symbol: string, sources: CompanySources, read: (path: string) => Promise<any> = loadJson) {
  const file = encodeURIComponent(symbol) + ".json";
  const [core, rich, history, current, legacy] = await Promise.all([
    sources.core ? read("ticker/" + file) : null,
    sources.rich ? read("v5/news/" + file) : null,
    sources.history ? read("v5/history/" + file) : null,
    sources.earnings === "current" ? read("v5/earnings/" + file) : null,
    sources.earnings === "legacy" ? read("earnings/" + file) : null,
  ]);
  return resolveCompanyDetail(symbol, core, rich, history, current, legacy);
}
