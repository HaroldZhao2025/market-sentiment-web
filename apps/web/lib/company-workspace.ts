import type { EarningsArtifact } from "../app/earnings/[symbol]/EarningsIntelligenceClient";
import type { SeriesIn } from "../app/ticker/[symbol]/TickerClientV2";
import { currentNewsArchive } from "./company-scores";
import { mergeCompanyNews } from "./company-news";
import { fetchCompanyJson } from "./company-data";

export type CompanyMeta = { ticker?: string; name?: string; sector?: string; industry?: string; universe?: string };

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


function legacyToCurrent(symbol: string, raw: any): EarningsArtifact {
  const docs = Array.isArray(raw) ? raw : Array.isArray(raw?.docs) ? raw.docs : [];
  return { schema_version: 1, symbol, earnings_history: [], calls: [], call_links: [], filing_fallback: docs.map((doc: any) => ({ ts: String(doc?.ts ?? ""), title: String(doc?.title ?? ""), url: String(doc?.url ?? ""), source: String(doc?.source ?? "Legacy earnings source"), document_type: "legacy", S: typeof doc?.S === "number" ? doc.S : undefined })) };
}

export function resolveEarnings(symbol: string, current: any, legacy: any): EarningsArtifact {
  if (current && typeof current === "object" && !Array.isArray(current)) return current;
  return legacy ? legacyToCurrent(symbol, legacy) : { schema_version: 8, symbol, earnings_history: [], calls: [], call_links: [], filing_fallback: [] };
}

export async function loadEarningsArtifact(symbol: string, signal?: AbortSignal): Promise<EarningsArtifact> {
  const name = encodeURIComponent(symbol) + ".json";
  const current = await fetchCompanyJson<EarningsArtifact>("v5/earnings/" + name, signal);
  const legacy = current ? null : await fetchCompanyJson("earnings/" + name, signal);
  return resolveEarnings(symbol, current, legacy);
}

export function assembleCompanyWorkspace(core: any, rich: any, extendedHistory: any, earnings: EarningsArtifact) {
  const { news, total: newsTotal, latestArticleAt } = mergeCompanyNews(currentNewsArchive(rich), core);
  const extendedSeries = extendedHistory ? buildSeries(extendedHistory) : null;
  const coreSeries = core ? buildSeries(core) : null;
  const series = extendedSeries && extendedSeries.date.length > 0 ? extendedSeries : coreSeries;
  return { news, newsTotal, latestArticleAt, series, earnings };
}

export async function loadCompanyWorkspace(symbol: string, signal?: AbortSignal) {
  const name = encodeURIComponent(symbol) + ".json";
  const [core, rich, history, earnings] = await Promise.all([
    fetchCompanyJson("ticker/" + name, signal),
    fetchCompanyJson("v5/news/" + name, signal),
    fetchCompanyJson("v5/history/" + name, signal),
    loadEarningsArtifact(symbol, signal),
  ]);
  return assembleCompanyWorkspace(core, rich, history, earnings);
}
