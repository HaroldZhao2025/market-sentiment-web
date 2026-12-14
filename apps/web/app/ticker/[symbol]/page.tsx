import fs from "node:fs/promises";
import path from "node:path";
import CompanyVisual from "../../../components/CompanyVisual";
import type { EarningsArtifact } from "../../earnings/[symbol]/EarningsIntelligenceClient";
import CompanyDetailTabs from "./CompanyDetailTabs";
import { resolveCompanyDetail, type CompanySources } from "../../../lib/company-detail-data";

type CompanyMeta = { ticker?: string; name?: string; sector?: string; industry?: string; universe?: string };

export const dynamic = "error";
export const dynamicParams = false;
export const revalidate = false;

const DATA_ROOT = path.join(process.cwd(), "public", "data");

async function readJSON<T = any>(p: string): Promise<T | null> {
  try { return JSON.parse(await fs.readFile(p, "utf8")) as T; } catch { return null; }
}
async function loadUniverse() {
  return (await readJSON<{ companies?: CompanyMeta[] }>(path.join(DATA_ROOT, "v5", "universe.json")))?.companies ?? [];
}

export async function generateStaticParams() {
  const core = (await readJSON<string[]>(path.join(DATA_ROOT, "_tickers.json"))) || ["AAPL"];
  const symbols = new Set(core);
  for (const company of await loadUniverse()) {
    const symbol = String(company?.ticker || "").trim().toUpperCase();
    if (symbol) symbols.add(symbol);
  }
  return Array.from(symbols).sort().map((symbol) => ({ symbol }));
}

export default async function Page({ params }: { params: { symbol: string } }) {
  const symbol = (params.symbol || "").toUpperCase();
  const companies = await loadUniverse();
  const company = companies.find((row) => String(row.ticker || "").toUpperCase() === symbol);
  const [core, rich, extendedHistory, currentEarnings] = await Promise.all([
    readJSON<any>(path.join(DATA_ROOT, "ticker", `${symbol}.json`)),
    readJSON<any>(path.join(DATA_ROOT, "v5", "news", `${symbol}.json`)),
    readJSON<any>(path.join(DATA_ROOT, "v5", "history", `${symbol}.json`)),
    readJSON<EarningsArtifact>(path.join(DATA_ROOT, "v5", "earnings", `${symbol}.json`)),
  ]);
  const current = currentEarnings && typeof currentEarnings === "object" ? currentEarnings : null;
  const legacy = current ? null : await readJSON<any>(path.join(DATA_ROOT, "earnings", `${symbol}.json`));
  const sources: CompanySources = { core: core !== null, rich: rich !== null, history: extendedHistory !== null, earnings: current ? "current" : legacy ? "legacy" : "none" };
  const { newsTotal, latestArticleAt, series, earnings } = resolveCompanyDetail(symbol, core, rich, extendedHistory, current, legacy);
  const historyDays = series?.date.length ?? 0;
  const callCount = Array.isArray(earnings.calls) ? earnings.calls.length : 0;
  const callLinks = Array.isArray(earnings.call_links) ? earnings.call_links.length : 0;

  return (
    <main className="space-y-6">
      <section className="flex flex-col gap-4 lg:flex-row lg:items-end lg:justify-between">
        <div className="flex items-center gap-4">
          <CompanyVisual ticker={symbol} name={company?.name} sector={company?.sector} size="lg" />
          <div className="min-w-0">
            <div className="eyebrow">{company?.universe || "U.S. company"}</div>
            <h1 className="mt-1 text-3xl font-semibold tracking-tight text-white">{company?.name || symbol}</h1>
            <div className="mt-1 flex flex-wrap gap-x-3 gap-y-1 text-xs text-neutral-500">
              <span className="font-mono text-neutral-300">{symbol}</span>
              {company?.sector ? <span>{company.sector}</span> : null}
              {company?.industry && company.industry !== "Unknown" ? <span>{company.industry}</span> : null}
            </div>
          </div>
        </div>
        <div className="flex flex-wrap gap-2 text-xs">
          <span className="pill">{newsTotal} news</span>
          {latestArticleAt ? <span className="pill">Latest article (UTC): {latestArticleAt.slice(0, 10)}</span> : null}
          {historyDays > 0 ? <span className="pill">{historyDays} trading days</span> : null}
          {callCount > 0 ? <span className="pill text-emerald-300">{callCount} structured call{callCount === 1 ? "" : "s"}</span> : callLinks > 0 ? <span className="pill">{callLinks} public call source{callLinks === 1 ? "" : "s"}</span> : <span className="pill text-neutral-600">Call search pending</span>}
        </div>
      </section>

      <CompanyDetailTabs key={symbol} symbol={symbol} sources={sources} newsTotal={newsTotal} calls={callCount} links={callLinks} />
    </main>
  );
}
