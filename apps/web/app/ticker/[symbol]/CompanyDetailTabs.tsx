"use client";

import { useEffect, useState } from "react";
import EarningsIntelligenceClient from "../../earnings/[symbol]/EarningsIntelligenceClient";
import CompanyNewsArchive from "./CompanyNewsArchive";
import TickerClientV2 from "./TickerClientV2";
import { loadCompanyDetail, type CompanySources } from "../../../lib/company-detail-data";

type Tab = "news" | "earnings";
type Props = {
  symbol: string;
  sources: CompanySources;
  newsTotal: number;
  calls: number;
  links: number;
  initialTab?: Tab;
};

export default function CompanyDetailTabs({ symbol, sources, newsTotal, calls, links, initialTab = "news" }: Props) {
  const [tab, setTab] = useState<Tab>(initialTab);
  const [detail, setDetail] = useState<Awaited<ReturnType<typeof loadCompanyDetail>> | null>(null);
  const [error, setError] = useState(false);
  const [attempt, setAttempt] = useState(0);
  const { core, rich, history, earnings } = sources;
  useEffect(() => {
    let active = true;
    setDetail(null);
    setError(false);
    loadCompanyDetail(symbol, { core, rich, history, earnings }).then(
      value => { if (active) setDetail(value); },
      () => { if (active) setError(true); },
    );
    return () => { active = false; };
  }, [symbol, core, rich, history, earnings, attempt]);

  useEffect(() => {
    const sync = () => setTab(window.location.hash === "#earnings" ? "earnings" : "news");
    sync();
    window.addEventListener("hashchange", sync);
    return () => window.removeEventListener("hashchange", sync);
  }, []);

  const choose = (next: Tab) => {
    setTab(next);
    window.history.replaceState(null, "", `${window.location.pathname}${window.location.search}#${next}`);
  };

  return <div className="space-y-6">
    <div className="flex flex-wrap items-center justify-between gap-3 border-b border-white/10 pb-3">
      <div className="flex rounded-xl border border-white/10 bg-black/30 p-1" role="tablist" aria-label={`${symbol} company workspace`}>
        <button type="button" role="tab" aria-selected={tab === "news"} onClick={() => choose("news")} className={`rounded-lg px-4 py-2 text-sm transition ${tab === "news" ? "bg-white/10 text-white" : "text-neutral-500 hover:text-neutral-300"}`}>
          Daily News{newsTotal > 0 ? <span className="ml-2 rounded-full bg-white/[0.06] px-2 py-0.5 text-[10px] text-neutral-400">{newsTotal}</span> : null}
        </button>
        <button type="button" role="tab" aria-selected={tab === "earnings"} onClick={() => choose("earnings")} className={`rounded-lg px-4 py-2 text-sm transition ${tab === "earnings" ? "bg-white/10 text-white" : "text-neutral-500 hover:text-neutral-300"}`}>
          Earnings Call{(calls > 0 || links > 0) ? <span className="ml-2 rounded-full bg-emerald-400/10 px-2 py-0.5 text-[10px] text-emerald-300">{calls || links}</span> : null}
        </button>
      </div>
      <div className="text-xs text-neutral-600">News, history and calls in one workspace</div>
    </div>

    {error ? <div role="alert" className="card p-5 text-sm text-rose-300">Company data could not be loaded. <button type="button" className="underline" onClick={() => setAttempt(value => value + 1)}>Retry</button></div>
    : !detail ? <div role="status" className="card p-5 text-sm text-neutral-400">Loading company data…</div>
    : tab === "news" ? <div className="space-y-8">
      {detail.series ? <TickerClientV2 symbol={symbol} series={detail.series} news={detail.news} newsTotal={detail.newsTotal} /> : <div className="card p-5 text-sm text-neutral-500">Price history is still being fulfilled for this company.</div>}
      <CompanyNewsArchive news={detail.news} />
    </div> : <EarningsIntelligenceClient symbol={symbol} data={detail.earnings} />}
  </div>;
}