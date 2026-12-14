"use client";

import { useEffect, useState } from "react";
import Link from "next/link";
import CompanyVisual from "../../../components/CompanyVisual";
import CompanyDetailTabs from "./CompanyDetailTabs";
import EarningsIntelligenceClient from "../../earnings/[symbol]/EarningsIntelligenceClient";
import { loadCompanyWorkspace, loadEarningsArtifact, type CompanyMeta } from "../../../lib/company-workspace";

type State<T> = { data: T | null; error: string | null };
function useCompanyData<T>(symbol: string, loader: (symbol: string, signal?: AbortSignal) => Promise<T>) {
  const [attempt, setAttempt] = useState(0);
  const [state, setState] = useState<State<T>>({ data: null, error: null });
  useEffect(() => {
    const controller = new AbortController();
    setState({ data: null, error: null });
    loader(symbol, controller.signal).then(data => {
      if (!controller.signal.aborted) setState({ data, error: null });
    }).catch(error => {
      if (!controller.signal.aborted) setState({ data: null, error: String(error?.message || error) });
    });
    return () => controller.abort();
  }, [symbol, loader, attempt]);
  return { ...state, retry: () => setAttempt(value => value + 1) };
}

function Loading({ error, retry }: { error: string | null; retry: () => void }) {
  return <section className="card p-5 text-sm text-neutral-400" role={error ? "alert" : "status"}>
    {error ? <><p>Unable to load the published company data: {error}</p><button className="pill mt-3" onClick={retry}>Retry</button></> : "Loading published company data…"}
  </section>;
}

type Props = { symbol: string; company?: CompanyMeta };

export function CompanyWorkspaceClient({ symbol, company }: Props) {
  const state = useCompanyData(symbol, loadCompanyWorkspace);
  const { data } = state;
  const newsTotal = data?.newsTotal ?? 0;
  const latestArticleAt = data?.latestArticleAt;
  const historyDays = data?.series?.date.length ?? 0;
  const callCount = data?.earnings.calls?.length ?? 0;
  const callLinks = data?.earnings.call_links?.length ?? 0;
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
        {data ? <div className="flex flex-wrap gap-2 text-xs">
          <span className="pill">{newsTotal} news</span>
          {latestArticleAt ? <span className="pill">Latest article (UTC): {latestArticleAt.slice(0, 10)}</span> : null}
          {historyDays > 0 ? <span className="pill">{historyDays} trading days</span> : null}
          {callCount > 0 ? <span className="pill text-emerald-300">{callCount} structured call{callCount === 1 ? "" : "s"}</span> : callLinks > 0 ? <span className="pill">{callLinks} public call source{callLinks === 1 ? "" : "s"}</span> : <span className="pill text-neutral-600">Call search pending</span>}
        </div> : null}
      </section>
      {data ? <CompanyDetailTabs symbol={symbol} series={data.series} news={data.news} newsTotal={data.newsTotal} earnings={data.earnings} /> : <Loading error={state.error} retry={state.retry} />}
    </main>
  );
}

export function EarningsWorkspaceClient({ symbol, company }: Props) {
  const state = useCompanyData(symbol, loadEarningsArtifact);
  const data = state.data;
  const callCount = data?.calls?.length ?? 0;
  const sourceCount = data?.call_links?.length ?? 0;
  return <main className="space-y-7">
    <section className="flex flex-col gap-5 lg:flex-row lg:items-end lg:justify-between">
      <div className="flex items-center gap-4"><CompanyVisual ticker={symbol} name={company?.name} sector={company?.sector} size="lg" /><div><div className="eyebrow">Earnings</div><h1 className="mt-1 text-3xl font-semibold tracking-tight text-white">{company?.name || symbol}</h1><div className="mt-1 flex flex-wrap gap-x-3 text-xs text-neutral-500"><span className="font-mono text-neutral-300">{symbol}</span>{company?.sector ? <span>{company.sector}</span> : null}</div></div></div>
      <div className="flex flex-wrap gap-2">{data ? <><span className={`pill ${callCount > 0 ? "text-emerald-300" : ""}`}>{callCount} structured call{callCount === 1 ? "" : "s"}</span>{sourceCount > 0 ? <span className="pill">{sourceCount} public source{sourceCount === 1 ? "" : "s"}</span> : null}</> : null}<Link href={`/ticker/${encodeURIComponent(symbol)}#earnings`} className="pill">Open company workspace →</Link></div>
    </section>
    {data ? <EarningsIntelligenceClient symbol={symbol} data={data} /> : <Loading error={state.error} retry={state.retry} />}
  </main>;
}
