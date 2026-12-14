import fs from "node:fs/promises";
import path from "node:path";
import { EarningsWorkspaceClient } from "../../ticker/[symbol]/CompanyWorkspaceClient";
import type { CompanyMeta } from "../../../lib/company-workspace";

export const dynamic = "error";
export const dynamicParams = false;
export const revalidate = false;

async function readJson<T = any>(filePath: string): Promise<T | null> {
  try { return JSON.parse(await fs.readFile(filePath, "utf8")) as T; } catch { return null; }
}
async function loadCompanies(): Promise<CompanyMeta[]> {
  const publicData = path.join(process.cwd(), "public", "data");
  const data = await readJson<{ companies?: CompanyMeta[] }>(path.join(publicData, "v5", "universe.json"));
  return Array.isArray(data?.companies) ? data.companies : [];
}
async function loadSymbols(): Promise<string[]> {
  const publicData = path.join(process.cwd(), "public", "data");
  const core = await readJson<string[]>(path.join(publicData, "_tickers.json"));
  const symbols = new Set<string>(Array.isArray(core) ? core : ["AAPL"]);
  for (const company of await loadCompanies()) {
    const ticker = String(company?.ticker || "").trim().toUpperCase();
    if (ticker) symbols.add(ticker);
  }
  return Array.from(symbols).sort();
}

export async function generateStaticParams() { return (await loadSymbols()).map((symbol) => ({ symbol })); }


export default async function EarningsPage({ params }: { params: { symbol: string } }) {
  const symbol = String(params.symbol || "").toUpperCase();
  const company = (await loadCompanies()).find((row) => String(row.ticker || "").toUpperCase() === symbol);
  return <EarningsWorkspaceClient key={symbol} symbol={symbol} company={company} />;
}
