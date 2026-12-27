from __future__ import annotations

import argparse
import json
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import yfinance as yf

from market_sentiment.cli.build_v5_market import atomic_json, close_series, finite, load_json
from market_sentiment.earnings_store import merge_earnings, read_earnings
from market_sentiment.cli.fulfill_earnings_calls import coverage_summary, update_universe_earnings, validate_coverage_change
from market_sentiment.edgar import fetch_earnings_evidence, sec_batch_status
from market_sentiment.retained_transcripts import separate_mismatches
from market_sentiment.event_archive import load_article_archive, persist_event_archive
from market_sentiment.news_freshness import news_refresh_metadata
from market_sentiment.v5_earnings import build_free_earnings_intelligence
from market_sentiment.v5_events import article_events, merge_event_store
from market_sentiment.v5_news import collect_company_news, deduplicate_news
from market_sentiment.v5_universe import build_extended_universe
from market_sentiment.v6_events import build_event_store_v3
from market_sentiment.v6_news import ReusableNewsScorer


def object_rows(value: object) -> list[dict[str, Any]]:
    if not isinstance(value, list):
        return []
    return [row for row in value if isinstance(row, dict)]


def rotation_subset(companies: list[dict[str, Any]], limit: int, salt: int = 0) -> list[dict[str, Any]]:
    if limit <= 0 or limit >= len(companies):
        return companies
    offset = (date.today().toordinal() * 17 + salt) % len(companies)
    ordered = companies[offset:] + companies[:offset]
    return ordered[:limit]


def priority_subset(
    companies: list[dict[str, Any]],
    limit: int,
    artifact_dir: Path,
    list_field: str,
    salt: int = 0,
) -> list[dict[str, Any]]:
    """Prioritize companies with no usable artifact before normal rotation."""
    if limit <= 0:
        return []
    missing: list[dict[str, Any]] = []
    covered: list[dict[str, Any]] = []
    for company in companies:
        ticker = str(company.get("ticker") or "")
        payload = load_json(artifact_dir / f"{ticker}.json", {})
        rows = object_rows(payload.get(list_field) if isinstance(payload, dict) else None)
        if rows:
            covered.append(company)
        else:
            missing.append(company)
    if limit >= len(companies):
        return missing + covered
    selected = rotation_subset(missing, limit, salt=salt)
    remaining = limit - len(selected)
    return selected + (rotation_subset(covered, remaining, salt=salt) if remaining else [])


def earnings_call_links(news: list[dict[str, Any]], limit: int = 6) -> list[dict[str, Any]]:
    """Keep public call/transcript discovery links found in free news sources."""
    links: list[dict[str, Any]] = []
    seen: set[str] = set()
    for row in news:
        title = str(row.get("title") or row.get("headline") or "").strip()
        url = str(row.get("url") or "").strip()
        lower = title.lower()
        is_call = (
            "earnings call" in lower
            or "conference call" in lower
            or ("transcript" in lower and any(token in f" {lower} " for token in (" q1 ", " q2 ", " q3 ", " q4 ", " earnings ")))
        )
        if not title or not url or not is_call or url in seen:
            continue
        seen.add(url)
        links.append(
            {
                "title": title,
                "url": url,
                "ts": str(row.get("ts") or row.get("date") or ""),
                "source": str(row.get("source") or row.get("provider") or "Public source"),
                "provider": str(row.get("provider") or ""),
            }
        )
        if len(links) >= limit:
            break
    return links


def market_snapshots(tickers: list[str]) -> dict[str, dict[str, float | None]]:
    out: dict[str, dict[str, float | None]] = {}
    for start in range(0, len(tickers), 100):
        chunk = tickers[start : start + 100]
        try:
            frame = yf.download(chunk, period="10d", interval="1d", auto_adjust=False, group_by="ticker", threads=True, progress=False)
        except Exception:
            frame = pd.DataFrame()
        if frame is None or (len(chunk) > 1 and not isinstance(frame.columns, pd.MultiIndex)):
            continue
        for ticker in chunk:
            series = close_series(frame, ticker)
            if series is None:
                continue
            values = [float(x) for x in series.dropna().tolist() if finite(x) is not None]
            if not values:
                continue
            latest = values[-1]
            previous = values[-2] if len(values) >= 2 else None
            out[ticker] = {
                "latest_price": latest,
                "return_1d": latest / previous - 1 if previous else None,
            }
    return out


def core_sentiment(public_root: Path, ticker: str) -> float | None:
    obj = load_json(public_root / "data" / "ticker" / f"{ticker}.json", {})
    values = obj.get("S") if isinstance(obj, dict) else None
    if isinstance(values, list) and values:
        return finite(values[-1])
    return None


def _merge_call_links(primary: list[dict[str, Any]], secondary: list[dict[str, Any]], limit: int = 10) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for row in [*primary, *secondary]:
        url = str(row.get("url") or "").strip()
        if not url or url in seen:
            continue
        seen.add(url)
        out.append(row)
        if len(out) >= limit:
            break
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description="Refresh extended U.S. company intelligence using free public sources only.")
    parser.add_argument("--public-root", default="apps/web/public")
    parser.add_argument("--state-root", default="data/v5")
    parser.add_argument("--news-refresh-limit", type=int, default=200)
    parser.add_argument("--news-days", type=int, default=45)
    parser.add_argument("--news-max-items", type=int, default=40)
    parser.add_argument("--earnings-limit", type=int, default=25)
    parser.add_argument("--earnings-days", type=int, default=180)
    parser.add_argument("--score-news", action="store_true")
    parser.add_argument("--universe-only", action="store_true")
    args = parser.parse_args()

    public_root = Path(args.public_root)
    state_root = Path(args.state_root)
    v5_public = public_root / "data" / "v5"
    news_dir = v5_public / "news"
    earnings_dir = v5_public / "earnings"
    news_dir.mkdir(parents=True, exist_ok=True)
    earnings_dir.mkdir(parents=True, exist_ok=True)
    state_root.mkdir(parents=True, exist_ok=True)

    companies = build_extended_universe()
    if len(companies) < 1300:
        raise RuntimeError(f"Composite universe unexpectedly small: {len(companies)}")

    previous_payload = load_json(v5_public / "universe.json", {})
    previous_rows = object_rows(previous_payload.get("companies") if isinstance(previous_payload, dict) else None)
    previous = {str(row.get("ticker")): row for row in previous_rows if row.get("ticker")}

    snapshots = market_snapshots([str(company["ticker"]) for company in companies])
    for company in companies:
        ticker = str(company["ticker"])
        prior = previous.get(ticker, {})
        snap = snapshots.get(ticker, {})
        company["latest_price"] = snap.get("latest_price", prior.get("latest_price"))
        company["return_1d"] = snap.get("return_1d", prior.get("return_1d"))
        company["sentiment"] = core_sentiment(public_root, ticker)
        if company["sentiment"] is None:
            company["sentiment"] = prior.get("sentiment")
        for field in ("news_count", "latest_article_at_utc", "history_available"):
            if field in prior:
                company[field] = prior[field]
        company["earnings_available"] = (earnings_dir / f"{ticker}.json").exists()

    existing_news_files = len(list(news_dir.glob("*.json")))
    bootstrap_news = existing_news_files < int(len(companies) * 0.90)
    effective_news_limit = max(args.news_refresh_limit, 200) if bootstrap_news else args.news_refresh_limit
    refresh_companies: list[dict[str, Any]] = (
        [] if args.universe_only else priority_subset(companies, effective_news_limit, news_dir, "articles", salt=31)
    )

    scorer = ReusableNewsScorer(state_root / "headline_scores.json.gz", batch_size=32) if args.score_news else None
    if scorer is not None:
        scorer.defer_writes = True
    new_events: list[dict[str, Any]] = []

    for index, company in enumerate(refresh_companies, 1):
        ticker = str(company["ticker"])
        company_name = str(company.get("name") or "")
        news = collect_company_news(
            ticker,
            days=args.news_days,
            max_items=args.news_max_items,
            company_name=company_name,
        )
        old = load_json(news_dir / f"{ticker}.json", {})
        old = old if isinstance(old, dict) else {}
        old_articles = object_rows(old.get("articles"))
        # This workflow's short refresh must not replace the deep company archive.
        fetched = news
        news = deduplicate_news([*old_articles, *fetched])
        if scorer is not None and news:
            news = scorer.score(news)
        elif news:
            old_scores = {str(row.get("title_key")): row.get("s") for row in old_articles if row.get("title_key")}
            for row in news:
                if row.get("title_key") in old_scores:
                    row["s"] = old_scores[row["title_key"]]

        scores = [value for value in (finite(row.get("s")) for row in news) if value is not None]
        metadata = news_refresh_metadata(old, fetched, news, datetime.now(timezone.utc))
        company["latest_article_at_utc"] = metadata["latest_article_at_utc"]
        atomic_json(
            news_dir / f"{ticker}.json",
            {
                **old,
                "schema_version": max(5, int(old.get("schema_version") or 5)),
                "symbol": ticker,
                "source_policy": "free_public_only",
                **metadata,
                "article_count": len(news),
                "scored_article_count": len(scores),
                "sentiment_mean": sum(scores) / len(scores) if scores else None,
                "articles": news,
            },
        )
        company["news_count"] = len(news)
        if scores:
            company["sentiment"] = sum(scores) / len(scores)
        new_events.extend(article_events(company, news))
        if index % 20 == 0:
            print(f"[NEWS] refreshed {index}/{len(refresh_companies)}")

    if scorer is not None:
        scorer.flush()

    effective_earnings_limit = max(args.earnings_limit, 25)
    earnings_targets = (
        [] if args.universe_only else priority_subset(companies, effective_earnings_limit, earnings_dir, "earnings_history", salt=97)
    )
    company_by_ticker = {str(company["ticker"]): company for company in companies}
    end = pd.Timestamp.now(tz="UTC")
    start = end - pd.Timedelta(days=max(30, args.earnings_days))

    sec_errors = sec_skipped = 0
    for index, company in enumerate(earnings_targets, 1):
        ticker = str(company["ticker"])
        sec_evidence = []
        if sec_batch_status()["circuit_open"]:
            sec_skipped += 1
        else:
            try:
                sec_evidence = fetch_earnings_evidence(ticker, start.date().isoformat(), end.date().isoformat())
                sec_errors += int(any(r.get("sec_error") for r in sec_evidence))
            except (OSError, ValueError):
                sec_errors += 1
        artifact = build_free_earnings_intelligence(ticker, sec_evidence)

        news_payload = load_json(news_dir / f"{ticker}.json", {})
        news_rows = object_rows(news_payload.get("articles") if isinstance(news_payload, dict) else None)
        artifact["call_links"] = _merge_call_links(
            object_rows(artifact.get("call_links")),
            earnings_call_links(news_rows),
        )
        path = earnings_dir / f"{ticker}.json"
        artifact = merge_earnings(read_earnings(path), artifact)
        atomic_json(path, separate_mismatches(ticker, artifact))
        company_by_ticker[ticker]["earnings_available"] = bool(
            artifact.get("calls")
            or artifact.get("call_links")
            or artifact.get("filing_fallback")
            or artifact.get("earnings_history")
        )
        if index % 10 == 0:
            print(f"[EARNINGS] refreshed {index}/{len(earnings_targets)}")

    # Backfill free public call links from all retained news artifacts.
    for company in companies:
        ticker = str(company["ticker"])
        news_payload = load_json(news_dir / f"{ticker}.json", {})
        news_rows = object_rows(news_payload.get("articles") if isinstance(news_payload, dict) else None)
        links = earnings_call_links(news_rows)
        if not links:
            continue
        earnings_path = earnings_dir / f"{ticker}.json"
        artifact = read_earnings(earnings_path)
        artifact.setdefault("schema_version", 5)
        artifact["symbol"] = ticker
        artifact.setdefault("earnings_history", [])
        artifact.setdefault("calls", [])
        artifact.setdefault("filing_fallback", [])
        artifact.setdefault("methodology", {"source_policy": "Free public sources only"})
        artifact = merge_earnings(artifact, {"call_links": links})
        atomic_json(earnings_path, separate_mismatches(ticker, artifact))
        company_by_ticker[ticker]["earnings_available"] = True

    existing_events = load_article_archive(v5_public, state_root)
    article_store = merge_event_store(existing_events, new_events)
    event_store_v3 = build_event_store_v3(article_store, window_days=2)
    persist_event_archive(v5_public, state_root, article_store, event_store_v3)

    print(f"SEC BATCH | {sec_batch_status()} companies_with_errors={sec_errors} skipped={sec_skipped}")
    earnings_artifact_count = len(list(earnings_dir.glob("*.json")))
    news_artifact_count = len(list(news_dir.glob("*.json")))
    payload = {
        "schema_version": 5,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "source_policy": "free_public_only",
        "news_sources": ["Yahoo public news via yfinance", "Google News RSS"],
        "earnings_sources": ["SEC EDGAR filings/exhibits", "public links discovered in SEC filings and public news", "Yahoo public earnings calendar"],
        "core_universe": "S&P 500 only for SPX weighting and attribution",
        "extended_universe": "S&P Composite 1500 coverage: S&P 500 + MidCap 400 + SmallCap 600, deduplicated",
        "company_count": len(companies),
        "news_refreshed_this_run": len(refresh_companies),
        "news_artifact_count": news_artifact_count,
        "earnings_refreshed_this_run": len(earnings_targets),
        "earnings_artifact_count": earnings_artifact_count,
        "companies": companies,
    }
    coverage = coverage_summary(companies, earnings_dir)
    # The batch status describes the last sweep. Coverage reflects all current
    # records, including updates from this independent refresh.
    coverage_path = v5_public / "earnings_coverage.json"
    validate_coverage_change(coverage_path, coverage)
    if coverage_path.exists():
        prior = json.loads(coverage_path.read_text(encoding="utf-8"))
        if "search_progress" in prior:
            coverage["search_progress"] = prior["search_progress"]
    update_universe_earnings(payload, coverage)
    call_link_companies = payload["earnings_call_link_companies"]
    structured_call_companies = payload["structured_call_companies"]
    sec_transcript_companies = payload["sec_transcript_companies"]
    atomic_json(coverage_path, coverage)
    atomic_json(v5_public / "universe.json", payload)
    atomic_json(state_root / "universe.json", payload)

    article_event_rows = object_rows(article_store.get("events") if isinstance(article_store, dict) else None)
    event_instance_rows = object_rows(event_store_v3.get("event_instances") if isinstance(event_store_v3, dict) else None)
    print(
        f"EXTENDED REFRESH OK | companies={len(companies)} news_refreshed={len(refresh_companies)} "
        f"news_artifacts={news_artifact_count} earnings_refreshed={len(earnings_targets)} "
        f"earnings_artifacts={earnings_artifact_count} call_links={call_link_companies} "
        f"structured_calls={structured_call_companies} sec_transcripts={sec_transcript_companies} "
        f"article_events={len(article_event_rows)} event_instances={len(event_instance_rows)}"
    )


if __name__ == "__main__":
    main()
