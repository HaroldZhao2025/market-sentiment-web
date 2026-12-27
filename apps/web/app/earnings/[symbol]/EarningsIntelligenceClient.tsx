"use client";

import { useMemo, useState } from "react";
import { useLanguage } from "../../../components/LanguageProvider";

type EarningsHistory = { date?: string; eps_estimate?: number | null; reported_eps?: number | null; surprise_pct?: number | null };
type Topic = { topic: string; mentions: number; sentiment: number | null };
type Turn = { turn?: number; speaker?: string; role?: string; section?: "prepared" | "qa" | string; sentiment?: number | null; word_count?: number | null; topic_hits?: string[]; uncertainty_hits?: number; forward_looking_hits?: number };
type Call = {
  score_version?: string;
  quarter?: string | null;
  date?: string | null;
  source?: string;
  source_url?: string;
  source_type?: string;
  transcript_word_count?: number;
  transcript_text_redistributed?: boolean;
  summary?: { turn_count?: number; scored_turn_count?: number; overall_sentiment?: number | null; prepared_sentiment?: number | null; qa_sentiment?: number | null; qa_tone_shift?: number | null; uncertainty_turn_rate?: number | null; forward_looking_turn_rate?: number | null; topics?: Topic[] };
  price_reaction?: { return_1d?: number | null; return_5d?: number | null };
  turns?: Turn[];
};
type Filing = { ts?: string; title?: string; url?: string; source?: string; document_type?: string; S?: number };
type CallLink = { title?: string; url?: string; source?: string; provider?: string; ts?: string };
export type EarningsArtifact = { schema_version?: number; symbol?: string; earnings_history?: EarningsHistory[]; calls?: Call[]; call_links?: CallLink[]; filing_fallback?: Filing[]; methodology?: Record<string, unknown> };

function finite(value: unknown): number | null {
  if (value === null || value === undefined || value === "") return null;
  const number = Number(value);
  return Number.isFinite(number) ? number : null;
}
function tone(value: number | null) {
  if (value == null) return "text-neutral-500";
  if (value > 0) return "text-emerald-300";
  if (value < 0) return "text-rose-300";
  return "text-neutral-300";
}
function signed(value: number | null, digits = 3) { return value == null ? "—" : `${value > 0 ? "+" : ""}${value.toFixed(digits)}`; }
function pct(value: number | null, digits = 1) { return value == null ? "—" : `${value > 0 ? "+" : ""}${(value * 100).toFixed(digits)}%`; }
function dateOnly(value?: string | null) { return value ? value.slice(0, 10) : "—"; }
// Keep in sync with market_sentiment.finbert.SCORE_VERSION. Legacy values
// used a different label mapping and cannot be compared to current scores.
const CURRENT_SCORE_VERSION = "prosus-finbert-pos-minus-neg-v2";
function completeCall(call: Call) {
  const summary = call.summary ?? {};
  return [summary.overall_sentiment, summary.prepared_sentiment, summary.qa_sentiment, summary.qa_tone_shift].every((value) => typeof value === "number" && Number.isFinite(value));
}
function linkKind(item: CallLink) {
  const title = String(item.title || "").toLowerCase();
  return title.includes("transcript") ? "Public transcript" : title.includes("webcast") || title.includes("replay") ? "Webcast / replay" : "Call source";
}

export default function EarningsIntelligenceClient({ symbol: _symbol, data }: { symbol: string; data: EarningsArtifact }) {
  const { locale } = useLanguage();
  const calls = Array.isArray(data.calls) ? data.calls : [];
  const pendingLabel = locale === "zh" ? "待重新评分" : "Rescoring pending";
  const links = (Array.isArray(data.call_links) ? data.call_links : []).filter((item) => item?.url && item?.title);
  const history = Array.isArray(data.earnings_history) ? data.earnings_history : [];
  const filings = Array.isArray(data.filing_fallback) ? data.filing_fallback : [];
  // Keep all records selectable, including partial and pre-migration calls.
  const usableCalls = [...calls.filter(completeCall), ...calls.filter((item) => !completeCall(item))];
  const [callIndex, setCallIndex] = useState(0);
  const [section, setSection] = useState<"all" | "prepared" | "qa">("all");
  const [turnLimit, setTurnLimit] = useState(20);
  const call = usableCalls[Math.min(callIndex, Math.max(0, usableCalls.length - 1))] ?? null;
  const summary = call?.summary ?? {};
  const pending = !!call && call.score_version !== CURRENT_SCORE_VERSION;
  const isComplete = call ? completeCall(call) : false;
  const visibleScore = (value: unknown) => !pending && typeof value === "number" ? finite(value) : null;
  const turns = useMemo(() => {
    const rows = Array.isArray(call?.turns) ? call!.turns! : [];
    return rows.filter((turn) => section === "all" || turn.section === section).slice(0, turnLimit);
  }, [call, section, turnLimit]);
  const numberFormat = useMemo(() => new Intl.NumberFormat(locale === "zh" ? "zh-CN" : "en-US"), [locale]);

  return <div className="space-y-7">
    {usableCalls.length > 1 ? (
      <label className="flex flex-wrap items-center gap-3 text-sm text-neutral-300">
        {locale === "zh" ? "选择电话会" : "Select a call"}
        <select value={callIndex} onChange={(event) => { setCallIndex(Number(event.target.value)); setSection("all"); setTurnLimit(20); }}
          className="max-w-full rounded-xl border border-white/10 bg-neutral-900 px-3 py-2 text-xs text-neutral-300">
          {usableCalls.map((item, index) => (
            <option key={`${item.source_url}-${index}`} value={index}>
              {item.quarter || `Call ${index + 1}`} · {dateOnly(item.date)}
              {item.score_version !== CURRENT_SCORE_VERSION ? ` · ${pendingLabel}` : ""}
              {!completeCall(item) ? (locale === "zh" ? " · 数据不完整" : " · Incomplete") : ""}
            </option>
          ))}
        </select>
      </label>
    ) : null}
    {pending ? (
      <section role="status" className="rounded-2xl border border-amber-400/25 bg-amber-400/5 p-5 md:p-6">
        <h2 className="font-semibold text-amber-200">{pendingLabel} · {dateOnly(call?.date)}</h2>
        <p className="mt-2 max-w-2xl text-sm leading-6 text-neutral-300">
          {locale === "zh"
            ? "这场电话会使用了旧版评分方法。历史记录已保留，待用原文重新评分并通过校验后，再显示整场、主题和发言的情绪分数。"
            : "This call used an earlier scoring method. Its history is preserved. Call, topic and speaker scores will appear once the original transcript has been rescored and verified."}
        </p>
      </section>
    ) : isComplete ? <section className="grid gap-3 md:grid-cols-2 xl:grid-cols-4">
      <div className="kpi"><div className="kpi-label">Overall call tone</div><div className={`kpi-value ${tone(finite(summary.overall_sentiment))}`}>{signed(finite(summary.overall_sentiment))}</div><div className="kpi-sub">FinBERT across scored turns</div></div>
      <div className="kpi"><div className="kpi-label">Prepared remarks</div><div className={`kpi-value ${tone(finite(summary.prepared_sentiment))}`}>{signed(finite(summary.prepared_sentiment))}</div><div className="kpi-sub">Management prepared section</div></div>
      <div className="kpi"><div className="kpi-label">Q&amp;A tone</div><div className={`kpi-value ${tone(finite(summary.qa_sentiment))}`}>{signed(finite(summary.qa_sentiment))}</div><div className="kpi-sub">Analyst Q&amp;A section</div></div>
      <div className="kpi"><div className="kpi-label">Q&amp;A tone shift</div><div className={`kpi-value ${tone(finite(summary.qa_tone_shift))}`}>{signed(finite(summary.qa_tone_shift))}</div><div className="kpi-sub">Q&amp;A minus prepared</div></div>
    </section> : <section className="rounded-2xl border border-white/10 bg-white/[0.025] p-5 md:p-6">
      <div className="flex flex-col gap-4 md:flex-row md:items-center md:justify-between">
        <div><div className="eyebrow">Call status</div><h2 className="mt-2 text-xl font-semibold text-white">{calls.length ? "Structured call is incomplete" : links.length ? "Public call sources found" : "No structured free-public transcript yet"}</h2><p className="mt-2 max-w-2xl text-sm leading-6 text-neutral-500">Prepared/Q&amp;A analytics appear only when free-public transcript text is successfully parsed. Filing and news links are never presented as transcript text.</p></div>
        <div className="flex gap-2 text-xs"><span className="pill">{links.length} public source{links.length === 1 ? "" : "s"}</span><span className="pill">{filings.length} filing{filings.length === 1 ? "" : "s"}</span></div>
      </div>
    </section>}

    {links.length ? <section className="space-y-3">
      <div><div className="eyebrow">Public sources</div><h2 className="section-title mt-1">Call and transcript links</h2><p className="section-copy">A public link is shown as a source; it counts as a structured call only after transcript parsing succeeds.</p></div>
      <div className="grid gap-3 md:grid-cols-2">{links.slice(0, 12).map((item, index) => <a key={`${item.url}-${index}`} href={item.url} target="_blank" rel="noreferrer" className="card card-hover block p-4"><div className="flex items-center justify-between gap-3"><span className="rounded-lg border border-white/10 px-2 py-1 text-[10px] uppercase tracking-wider text-neutral-500">{linkKind(item)}</span><span className="text-[11px] text-neutral-600">{dateOnly(item.ts)}</span></div><div className="mt-3 text-sm font-medium leading-6 text-neutral-200">{item.title}</div><div className="mt-2 text-[11px] text-neutral-600">{item.source || item.provider || "Public source"}</div></a>)}</div>
    </section> : null}

    {call ? <section className="grid gap-4 xl:grid-cols-[minmax(0,1.35fr)_minmax(320px,.65fr)]">
      <div className="card p-5"><div className="flex flex-wrap items-start justify-between gap-4"><div><div className="eyebrow">Call diagnostics</div><h2 className="section-title mt-1">Management tone under questioning</h2></div></div>
        <div className="mt-5 grid gap-3 sm:grid-cols-2 lg:grid-cols-4"><div className="rounded-xl border border-white/10 bg-black/20 p-3"><div className="kpi-label">Uncertainty</div><div className="mt-1 font-mono text-lg text-neutral-200">{pct(finite(summary.uncertainty_turn_rate))}</div></div><div className="rounded-xl border border-white/10 bg-black/20 p-3"><div className="kpi-label">Forward-looking</div><div className="mt-1 font-mono text-lg text-neutral-200">{pct(finite(summary.forward_looking_turn_rate))}</div></div><div className="rounded-xl border border-white/10 bg-black/20 p-3"><div className="kpi-label">Transcript words</div><div className="mt-1 font-mono text-lg text-neutral-200">{call.transcript_word_count == null ? "—" : numberFormat.format(call.transcript_word_count)}</div></div><div className="rounded-xl border border-white/10 bg-black/20 p-3"><div className="kpi-label">Source</div>{call.source_url ? <a href={call.source_url} target="_blank" rel="noreferrer" className="mt-1 block truncate text-sm text-sky-300 hover:underline">{call.source || "Public transcript"}</a> : <div className="mt-1 text-sm text-neutral-500">{call.source || "—"}</div>}</div></div>
      </div>
      <div className="card p-5"><div className="eyebrow">Topics</div><h2 className="section-title mt-1">What management discussed</h2><div className="mt-4 space-y-3">{(summary.topics || []).length ? (summary.topics || []).map((topic) => <div key={topic.topic} className="rounded-xl border border-white/10 bg-black/20 p-3"><div className="flex items-center justify-between gap-3"><div><div className="text-sm font-medium text-neutral-200">{topic.topic}</div><div className="mt-1 text-[11px] text-neutral-600">{topic.mentions} turn{topic.mentions === 1 ? "" : "s"}</div></div><div className={`font-mono text-xs ${tone(visibleScore(topic.sentiment))}`}>{signed(visibleScore(topic.sentiment))}</div></div></div>) : <div className="text-sm text-neutral-500">No topic diagnostics in this call.</div>}</div></div>
    </section> : null}

    <section className="space-y-3"><div><div className="eyebrow">Results</div><h2 className="section-title mt-1">Earnings surprise history</h2></div>{history.length ? <div className="table-shell overflow-x-auto"><table className="w-full min-w-[680px] text-sm"><thead className="border-b border-white/10 bg-white/[0.025] text-left text-[11px] uppercase tracking-[0.1em] text-neutral-600"><tr><th className="px-4 py-3">Date</th><th className="px-4 py-3 text-right">EPS estimate</th><th className="px-4 py-3 text-right">Reported EPS</th><th className="px-4 py-3 text-right">Surprise</th></tr></thead><tbody>{history.map((row, index) => { const surprise = finite(row.surprise_pct); return <tr key={`${row.date}-${index}`} className="border-b border-white/[0.06] last:border-0"><td className="px-4 py-3 font-mono text-xs text-neutral-500">{dateOnly(row.date)}</td><td className="px-4 py-3 text-right font-mono text-neutral-300">{finite(row.eps_estimate)?.toFixed(3) ?? "—"}</td><td className="px-4 py-3 text-right font-mono text-neutral-300">{finite(row.reported_eps)?.toFixed(3) ?? "—"}</td><td className={`px-4 py-3 text-right font-mono ${tone(surprise)}`}>{surprise == null ? "—" : `${surprise > 0 ? "+" : ""}${surprise.toFixed(2)}%`}</td></tr>; })}</tbody></table></div> : <div className="card p-4 text-sm text-neutral-500">No EPS surprise history is available yet.</div>}</section>

    {call && turns.length ? <section className="space-y-3"><div className="flex flex-wrap items-end justify-between gap-4"><div><div className="eyebrow">Call turns</div><h2 className="section-title mt-1">Speaker-level diagnostics</h2><p className="section-copy">Only derived speaker, section and sentiment metrics are published; third-party transcript body text is not redistributed.</p></div><div className="flex rounded-xl border border-white/10 bg-black/30 p-1">{(["all", "prepared", "qa"] as const).map((value) => <button key={value} type="button" onClick={() => { setSection(value); setTurnLimit(20); }} className={`rounded-lg px-3 py-2 text-xs ${section === value ? "bg-white/10 text-white" : "text-neutral-500"}`}>{value === "all" ? "All" : value === "prepared" ? "Prepared" : "Q&A"}</button>)}</div></div><div className="grid gap-2 md:grid-cols-2">{turns.map((turn, index) => <div key={`${turn.turn}-${index}`} className="rounded-xl border border-white/[0.08] bg-white/[0.02] p-4"><div className="flex items-start justify-between gap-3"><div><div className="font-medium text-neutral-200">{turn.speaker || "Unknown speaker"}</div><div className="mt-1 text-[11px] text-neutral-600">{turn.section || "—"} · {turn.word_count ?? 0} words</div></div><span className={`font-mono text-xs ${tone(visibleScore(turn.sentiment))}`}>{signed(visibleScore(turn.sentiment))}</span></div>{turn.topic_hits?.length ? <div className="mt-3 flex flex-wrap gap-1.5">{turn.topic_hits.map((topic) => <span key={topic} className="rounded-full border border-white/10 px-2 py-1 text-[10px] text-neutral-500">{topic}</span>)}</div> : null}</div>)}</div>{(call.turns?.length || 0) > turnLimit ? <button type="button" onClick={() => setTurnLimit((value) => value + 20)} className="rounded-xl border border-white/10 bg-white/[0.04] px-4 py-2 text-sm text-neutral-300 hover:bg-white/[0.07]">Show more turns</button> : null}</section> : null}

    {filings.length ? <section className="space-y-3"><div><div className="eyebrow">SEC &amp; IR</div><h2 className="section-title mt-1">Supporting earnings material</h2></div><div className="grid gap-3 md:grid-cols-2">{filings.map((filing, index) => <a key={`${filing.url}-${index}`} href={filing.url} target="_blank" rel="noreferrer" className="card card-hover p-4"><div className="text-[11px] text-neutral-600">{dateOnly(filing.ts)} · {filing.source || "SEC EDGAR"}</div><div className="mt-2 text-sm font-medium leading-6 text-neutral-200">{filing.title || "Untitled filing"}</div><div className="mt-1 text-[10px] uppercase tracking-[0.1em] text-neutral-700">{filing.document_type || "filing"}</div></a>)}</div></section> : null}
  </div>;
}