import fs from "node:fs/promises";
import path from "node:path";
import { CompanyWorkspaceClient } from "./CompanyWorkspaceClient";
import type { CompanyMeta } from "../../../lib/company-workspace";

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
  const company = (await loadUniverse()).find((row) => String(row.ticker || "").toUpperCase() === symbol);
  return <CompanyWorkspaceClient key={symbol} symbol={symbol} company={company} />;
}
