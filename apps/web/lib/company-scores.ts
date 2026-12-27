// Shared by the company list, news workspace and earnings details. The core
// S&P feed has its own validated scoring pipeline and is handled separately.
export const CURRENT_SCORE_VERSION = "prosus-finbert-pos-minus-neg-v2";

type ScoreRow = { score_version?: string; s?: unknown };
export type NewsArchive = { symbol?: string; articles?: ScoreRow[] };
type CallCoverage = { status?: string; complete_calls?: number; current_score_calls?: number };

export function currentCalls(version: unknown, coverage?: CallCoverage): number {
  const n = coverage?.current_score_calls;
  return version === CURRENT_SCORE_VERSION && coverage?.status === "complete"
    && typeof n === "number" && Number.isInteger(n) && n > 0 && n <= (coverage.complete_calls ?? 0) ? n : 0;
}

function isCurrent(row: ScoreRow | null): row is ScoreRow & { s: number } {
  return row?.score_version === CURRENT_SCORE_VERSION && typeof row.s === "number"
    && Number.isFinite(row.s) && Math.abs(row.s) <= 1;
}

export function currentNewsMean(ticker: string, archive: NewsArchive | null): number | null {
  if (!Array.isArray(archive?.articles) || archive.symbol !== ticker) return null;
  let sum = 0, n = 0;
  for (const item of archive.articles) {
    if (!isCurrent(item)) continue;
    sum += item.s;
    n++;
  }
  return n ? sum / n : null;
}

// Gate only the extended archive. Retain articles and let the independent
// core feed supply a valid score for the same headline during deduplication.
export function currentNewsArchive(input: unknown): unknown {
  if (!input || typeof input !== "object") return input;
  const archive = input as Record<string, unknown>;
  function clean(rows: unknown[]) {
    return rows.map(row => {
      if (!row || typeof row !== "object" || isCurrent(row as ScoreRow)) return row;
      return { ...row, s: null, probs: undefined, sentiment_label: undefined };
    });
  }
  if (Array.isArray(input)) return clean(input);
  if (Array.isArray(archive.news)) return { ...archive, news: clean(archive.news) };
  if (Array.isArray(archive.articles)) return { ...archive, articles: clean(archive.articles) };
  return input;
}
