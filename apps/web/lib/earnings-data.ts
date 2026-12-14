import type { EarningsArtifact } from "../app/earnings/[symbol]/EarningsIntelligenceClient";
import { loadJson } from "./paths";

export type EarningsSource = "current" | "legacy" | "none";
function legacyToCurrent(symbol: string, raw: any): EarningsArtifact {
  const docs = Array.isArray(raw) ? raw : Array.isArray(raw?.docs) ? raw.docs : [];
  return { schema_version: 1, symbol, earnings_history: [], calls: [], call_links: [], filing_fallback: docs.map((doc: any) => ({ ts: String(doc?.ts ?? ""), title: String(doc?.title ?? ""), url: String(doc?.url ?? ""), source: String(doc?.source ?? "Legacy earnings source"), document_type: "legacy", S: typeof doc?.S === "number" ? doc.S : undefined })) };
}

export function resolveEarnings(symbol: string, current: EarningsArtifact | null, legacy: any): EarningsArtifact {
  return current ?? (legacy ? legacyToCurrent(symbol, legacy) : { schema_version: 8, symbol, earnings_history: [], calls: [], call_links: [], filing_fallback: [] });
}
export async function loadEarningsData(symbol: string, source: EarningsSource, read: (p: string) => Promise<any> = loadJson) {
  const file = encodeURIComponent(symbol) + ".json";
  const current = source === "current" ? await read("v5/earnings/" + file) : null;
  const legacy = source === "legacy" ? await read("earnings/" + file) : null;
  return resolveEarnings(symbol, current, legacy);
}
