"use client";
import { useEffect, useState } from "react";
import EarningsIntelligenceClient, { type EarningsArtifact } from "./EarningsIntelligenceClient";
import { loadEarningsData, type EarningsSource } from "../../../lib/earnings-data";

export default function EarningsDataClient({ symbol, source }: { symbol: string; source: EarningsSource }) {
  const [data, setData] = useState<EarningsArtifact | null>(null);
  const [error, setError] = useState(false);
  const [attempt, setAttempt] = useState(0);
  useEffect(() => {
    let active = true;
    setData(null);
    setError(false);
    loadEarningsData(symbol, source).then(
      value => { if (active) setData(value); },
      () => { if (active) setError(true); },
    );
    return () => { active = false; };
  }, [symbol, source, attempt]);
  if (error) return <div role="alert" className="card p-5 text-sm text-rose-300">Earnings data could not be loaded. <button type="button" className="underline" onClick={() => setAttempt(value => value + 1)}>Retry</button></div>;
  if (!data) return <div role="status" className="card p-5 text-sm text-neutral-400">Loading earnings data…</div>;
  return <EarningsIntelligenceClient symbol={symbol} data={data} />;
}
