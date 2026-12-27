from __future__ import annotations

import argparse
import math
import os
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import requests
import yfinance as yf
from bs4 import BeautifulSoup

from market_sentiment.cli.build_v5_market import atomic_json, close_series, finite, load_json
from market_sentiment.v5_news import PUBLIC_UA, collect_company_news, deduplicate_news
from market_sentiment.v6_news import ReusableNewsScorer
from market_sentiment.history_stability import merge_company_history
from market_sentiment.news_freshness import latest_article_timestamp, news_refresh_metadata

GOOGLE_NEWS_RSS = "https://news.google.com/rss/search"


def rows(value: object) -> list[dict[str, Any]]:
    return [row for row in value if isinstance(row, dict)] if isinstance(value, list) else []


def load_companies(public_root: Path) -> list[dict[str, Any]]:
    payload = load_json(public_root / "data" / "v5" / "universe.json", {})
    companies = rows(payload.get("companies") if isinstance(payload, dict) else None)
    companies.sort(key=lambda row: str(row.get("ticker") or ""))
    return companies


def _ts(value: object) -> pd.Timestamp | None:
    parsed = pd.to_datetime(value, utc=True, errors="coerce")
    return None if pd.isna(parsed) else parsed


def google_news_window(ticker: str, company_name: str, start: pd.Timestamp, end: pd.Timestamp, count: int = 100) -> list[dict[str, Any]]:
    query_name = f'"{company_name}"' if company_name else ticker
    query = f'{query_name} {ticker} stock after:{start.date().isoformat()} before:{end.date().isoformat()}'
    try:
        response = requests.get(
            GOOGLE_NEWS_RSS,
            params={"q": query, "hl": "en-US", "gl": "US", "ceid": "US:en"},
            headers={"User-Agent": PUBLIC_UA},
            timeout=10,
        )
        response.raise_for_status()
        soup = BeautifulSoup(response.content, "xml")
    except Exception:
        return []

    out: list[dict[str, Any]] = []
    for item in soup.find_all("item")[: max(1, count)]:
        title = " ".join((item.title.get_text(" ", strip=True) if item.title else "").split())
        link = str(item.link.get_text(strip=True) if item.link else "").strip()
        published = _ts(item.pubDate.get_text(strip=True) if item.pubDate else "")
        if not title or published is None or published < start or published >= end:
            continue
        source_tag = item.find("source")
        source = " ".join(source_tag.get_text(" ", strip=True).split()) if source_tag else "Google News"
        description = item.description.get_text(" ", strip=True) if item.description else ""
        summary = " ".join(BeautifulSoup(description, "lxml").get_text(" ", strip=True).split())
        out.append(
            {
                "ts": published.isoformat(),
                "title": title,
                "summary": summary,
                "url": link,
                "source": source or "Google News",
                "provider": "google_news_rss",
            }
        )
    return out


def _finnhub_tokens() -> list[str]:
    raw = os.environ.get("FINNHUB_TOKENS", "").strip()
    tokens = [token.strip() for token in raw.split(",") if token.strip()]
    for name in ("FINNHUB_TOKEN", "FINNHUB_TOKEN_2"):
        value = os.environ.get(name, "").strip()
        if value and value not in tokens:
            tokens.append(value)
    return tokens


def collect_finnhub_history(companies: list[dict[str, Any]], days: int) -> dict[str, list[dict[str, Any]]]:
    """Backfill company news over a long date range when Finnhub credentials are configured."""
    tokens = _finnhub_tokens()
    if not tokens:
        print("[FINNHUB HISTORY] no token configured; continuing with public discovery sources", flush=True)
        return {}
    try:
        import finnhub
    except Exception:
        print("[FINNHUB HISTORY] finnhub-python unavailable; continuing without Finnhub", flush=True)
        return {}

    end = datetime.now(timezone.utc).date()
    start = end - timedelta(days=max(1, days))
    clients = [finnhub.Client(api_key=token) for token in tokens]
    out: dict[str, list[dict[str, Any]]] = {}
    saved = 0
    request_delay = max(0.2, 1.05 / max(1, len(tokens)))

    for index, company in enumerate(companies, 1):
        symbol = str(company.get("ticker") or "").upper()
        if not symbol:
            continue
        items: list[dict[str, Any]] = []
        for attempt in range(max(3, len(clients) * 2)):
            client = clients[(index + attempt - 1) % len(clients)]
            try:
                raw_items = client.company_news(symbol, _from=start.isoformat(), to=end.isoformat()) or []
                for item in raw_items:
                    if not isinstance(item, dict):
                        continue
                    try:
                        published = pd.Timestamp.fromtimestamp(int(item.get("datetime")), tz="UTC")
                    except Exception:
                        continue
                    title = str(item.get("headline") or "").strip()
                    if not title:
                        continue
                    items.append(
                        {
                            "ts": published.isoformat(),
                            "title": title,
                            "summary": str(item.get("summary") or title).strip(),
                            "url": str(item.get("url") or ""),
                            "source": str(item.get("source") or "Finnhub"),
                            "provider": "finnhub",
                        }
                    )
                break
            except Exception as exc:
                message = str(exc).lower()
                if "429" in message or "limit" in message:
                    time.sleep(max(1.0, request_delay * 2))
                    continue
                if attempt == 0:
                    time.sleep(0.5)
                else:
                    break
        if items:
            clean = deduplicate_news(items)
            out[symbol] = clean
            saved += len(clean)
        time.sleep(request_delay)
        if index % 50 == 0:
            print(f"[FINNHUB HISTORY] processed {index}/{len(companies)} retained={saved}", flush=True)

    print(f"[FINNHUB HISTORY] retained_items={saved} range={start.isoformat()}..{end.isoformat()}", flush=True)
    return out


def collect_historical_news(ticker: str, company_name: str, days: int, max_items: int) -> list[dict[str, Any]]:
    now = pd.Timestamp.now(tz="UTC")
    items = collect_company_news(ticker, days=min(days, 180), max_items=max_items, company_name=company_name)
    # Search explicit windows so older public results are not crowded out by the newest headlines.
    if days > 120:
        edges = list(range(0, min(days, 730) + 1, 120))
        if not edges or edges[-1] != min(days, 730):
            edges.append(min(days, 730))
        for left, right in zip(edges[:-1], edges[1:]):
            if right <= left:
                continue
            end = now - pd.Timedelta(days=left)
            start = now - pd.Timedelta(days=right)
            items.extend(google_news_window(ticker, company_name, start, end, count=100))
    return deduplicate_news(items)[: max(1, max_items)]


def history_ready(path: Path) -> bool:
    payload = load_json(path, {})
    if not isinstance(payload, dict):
        return False
    dates = payload.get("date")
    prices = payload.get("price")
    return isinstance(dates, list) and isinstance(prices, list) and min(len(dates), len(prices)) >= 30


def news_ready(path: Path) -> bool:
    payload = load_json(path, {})
    return isinstance(payload, dict) and isinstance(payload.get("articles"), list) and len(payload.get("articles") or []) > 0


def target_rows(companies: list[dict[str, Any]], news_dir: Path, history_dir: Path, attempts: dict[str, Any], batch_size: int) -> list[dict[str, Any]]:
    missing: list[dict[str, Any]] = []
    stale: list[dict[str, Any]] = []
    now = datetime.now(timezone.utc)
    for company in companies:
        symbol = str(company.get("ticker") or "").upper()
        if not symbol:
            continue
        if not history_ready(history_dir / f"{symbol}.json") or not news_ready(news_dir / f"{symbol}.json"):
            missing.append(company)
            continue
        meta = attempts.get(symbol) if isinstance(attempts.get(symbol), dict) else {}
        last = str(meta.get("last_attempt_utc") or "")
        try:
            last_dt = datetime.fromisoformat(last.replace("Z", "+00:00")) if last else None
        except ValueError:
            last_dt = None
        if last_dt is None or now - last_dt >= timedelta(days=7):
            stale.append(company)
    return (missing + stale)[: max(1, batch_size)]


def download_price_history(symbols: list[str], period: str = "2y") -> dict[str, tuple[list[str], list[float | None]]]:
    if not symbols:
        return {}
    try:
        frame = yf.download(
            symbols,
            period=period,
            interval="1d",
            auto_adjust=False,
            group_by="ticker",
            threads=True,
            progress=False,
        )
    except Exception:
        frame = pd.DataFrame()
    if frame is None or (len(symbols) > 1 and not isinstance(frame.columns, pd.MultiIndex)):
        return {}
    out: dict[str, tuple[list[str], list[float | None]]] = {}
    for symbol in symbols:
        series = close_series(frame, symbol)
        if series is None or series.empty:
            continue
        dates: list[str] = []
        prices: list[float | None] = []
        for idx, value in series.items():
            number = finite(value)
            if number is None or number <= 0:
                continue
            stamp = pd.Timestamp(idx)
            dates.append(stamp.date().isoformat())
            prices.append(float(number))
        if dates:
            out[symbol] = (dates, prices)
    return out


def merge_news(existing: list[dict[str, Any]], fresh: list[dict[str, Any]], max_items: int) -> list[dict[str, Any]]:
    return deduplicate_news([*fresh, *existing])[: max(1, max_items)]


def daily_sentiment(news: list[dict[str, Any]]) -> dict[str, float]:
    bucket: dict[str, list[float]] = defaultdict(list)
    for item in news:
        value = finite(item.get("s"))
        stamp = _ts(item.get("ts"))
        if value is None or stamp is None:
            continue
        bucket[stamp.date().isoformat()].append(float(value))
    return {day: sum(values) / len(values) for day, values in bucket.items() if values}


def history_payload(symbol: str, dates: list[str], prices: list[float | None], news: list[dict[str, Any]]) -> dict[str, Any]:
    by_day = daily_sentiment(news)
    sentiment: list[float | None] = []
    observed: list[bool] = []
    for day in dates:
        value = by_day.get(day)
        sentiment.append(round(value, 6) if value is not None else None)
        observed.append(value is not None)
    return {
        "schema_version": 2,
        "symbol": symbol,
        "source_policy": "free_public_only",
        "updated_at_utc": datetime.now(timezone.utc).isoformat(),
        "price_source": "Yahoo Finance public market data via yfinance",
        "sentiment_source": "Scored retained free-public news including Finnhub when configured; missing days remain missing",
        "date": dates,
        "price": prices,
        "sentiment": sentiment,
        "sentiment_observed": observed,
    }


def coverage(companies: list[dict[str, Any]], news_dir: Path, history_dir: Path, attempts: dict[str, Any]) -> dict[str, Any]:
    news_count = 0
    recent_news_count = 0
    now = datetime.now(timezone.utc)
    recent_cutoff = (now - timedelta(days=7)).isoformat()
    history_count = 0
    attempted = 0
    company_rows: list[dict[str, Any]] = []
    for company in companies:
        symbol = str(company.get("ticker") or "").upper()
        news_payload = load_json(news_dir / f"{symbol}.json", {})
        articles = rows(news_payload.get("articles") if isinstance(news_payload, dict) else None)
        n_ready = bool(articles)
        latest_article = latest_article_timestamp(articles, now)
        recent = latest_article is not None and latest_article >= recent_cutoff
        recent_news_count += int(recent)
        h_ready = history_ready(history_dir / f"{symbol}.json")
        meta = attempts.get(symbol) if isinstance(attempts.get(symbol), dict) else {}
        if n_ready:
            news_count += 1
        if h_ready:
            history_count += 1
        if meta:
            attempted += 1
        company_rows.append(
            {
                "ticker": symbol,
                "news_ready": n_ready,
                "history_ready": h_ready,
                "attempted": bool(meta),
                "article_count": len(articles),
                "latest_article_at_utc": latest_article,
                "news_recent": recent,
                "last_attempt_utc": meta.get("last_attempt_utc"),
                "last_refresh_status": meta.get("refresh_status"),
                "last_new_article_count": meta.get("new_article_count"),
                "history_days": int(meta.get("history_days") or 0),
            }
        )
    total = max(1, len(companies))
    return {
        "schema_version": 1,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "source_policy": "free_public_only",
        "company_count": len(companies),
        "news_ready_count": news_count,
        "news_recency_window_days": 7,
        "news_recent_count": recent_news_count,
        "news_recent_coverage_rate": round(recent_news_count / total, 6),
        "history_ready_count": history_count,
        "attempted_count": attempted,
        "news_coverage_rate": round(news_count / total, 6),
        "history_coverage_rate": round(history_count / total, 6),
        "companies": company_rows,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--public-root", default="apps/web/public")
    parser.add_argument("--batch-size", type=int, default=120)
    parser.add_argument("--news-days", type=int, default=730)
    parser.add_argument("--news-max-items", type=int, default=240)
    parser.add_argument("--history-period", default="2y")
    parser.add_argument("--workers", type=int, default=12)
    parser.add_argument("--score-cache", default="data/v5/headline_scores.json.gz")
    args = parser.parse_args()

    public_root = Path(args.public_root)
    v5 = public_root / "data" / "v5"
    news_dir = v5 / "news"
    history_dir = v5 / "history"
    news_dir.mkdir(parents=True, exist_ok=True)
    history_dir.mkdir(parents=True, exist_ok=True)
    attempts_path = v5 / "company_data_fulfillment_attempts.json"
    attempts_payload = load_json(attempts_path, {})
    attempts = attempts_payload.get("symbols") if isinstance(attempts_payload, dict) and isinstance(attempts_payload.get("symbols"), dict) else {}

    companies = load_companies(public_root)
    if len(companies) < 1300:
        raise RuntimeError(f"Company universe unexpectedly small: {len(companies)}")
    targets = target_rows(companies, news_dir, history_dir, attempts, args.batch_size)
    if not targets:
        result = coverage(companies, news_dir, history_dir, attempts)
        atomic_json(v5 / "company_data_coverage.json", result)
        print(
            f"COMPANY DATA FULFILLMENT OK | no pending companies | news={result['news_ready_count']}/{result['company_count']} "
            f"history={result['history_ready_count']}/{result['company_count']}"
        )
        return

    symbols = [str(row.get("ticker") or "").upper() for row in targets]
    prices = download_price_history(symbols, period=args.history_period)
    finnhub_items = collect_finnhub_history(targets, args.news_days)

    fetched: dict[str, list[dict[str, Any]]] = {}
    fetch_errors: dict[str, str] = {}
    with ThreadPoolExecutor(max_workers=max(1, min(args.workers, 24))) as pool:
        futures = {
            pool.submit(
                collect_historical_news,
                str(company.get("ticker") or "").upper(),
                str(company.get("name") or ""),
                args.news_days,
                args.news_max_items,
            ): company
            for company in targets
        }
        for future in as_completed(futures):
            company = futures[future]
            symbol = str(company.get("ticker") or "").upper()
            try:
                public_items = future.result()
            except Exception as exc:
                public_items = []
                # Do not expose exception messages that might contain credentials.
                fetch_errors[symbol] = type(exc).__name__
            fetched[symbol] = deduplicate_news([*public_items, *finnhub_items.get(symbol, [])])[: max(1, args.news_max_items)]

    scorer = ReusableNewsScorer(Path(args.score_cache), batch_size=48)
    # Persist once per batch, not once per company for a growing archive.
    scorer.defer_writes = True
    now = datetime.now(timezone.utc)
    universe_payload = load_json(v5 / "universe.json", {})
    universe_companies = rows(universe_payload.get("companies") if isinstance(universe_payload, dict) else None)
    universe_by_symbol = {str(row.get("ticker") or "").upper(): row for row in universe_companies}

    batch_new_articles = 0
    batch_nonempty_fetches = 0
    for index, company in enumerate(targets, 1):
        symbol = str(company.get("ticker") or "").upper()
        existing_payload = load_json(news_dir / f"{symbol}.json", {})
        existing = rows(existing_payload.get("articles") if isinstance(existing_payload, dict) else None)
        combined = merge_news(existing, fetched.get(symbol, []), args.news_max_items)
        if combined:
            combined = scorer.score(combined)
        scores = [value for value in (finite(item.get("s")) for item in combined) if value is not None]
        freshness = news_refresh_metadata(
            existing_payload, fetched.get(symbol, []), combined, now,
            fetch_error_type=fetch_errors.get(symbol),
        )
        batch_new_articles += freshness["new_article_count"]
        batch_nonempty_fetches += int(freshness["fetched_article_count"] > 0)
        atomic_json(
            news_dir / f"{symbol}.json",
            {
                "schema_version": 6,
                "symbol": symbol,
                "source_policy": "free_public_only",
                **freshness,
                "history_days_requested": args.news_days,
                "article_count": len(combined),
                "scored_article_count": len(scores),
                "sentiment_mean": sum(scores) / len(scores) if scores else None,
                "articles": combined,
            },
        )

        date_price = prices.get(symbol)
        if date_price:
            dates, price_values = date_price
            history_path = history_dir / f"{symbol}.json"
            prior_history = load_json(history_path, {})
            fresh_history = history_payload(symbol, dates, price_values, combined)
            stable_history = merge_company_history(prior_history, fresh_history, now.date())
            atomic_json(history_path, stable_history)
            dates = stable_history["date"]
        else:
            old_history = load_json(history_dir / f"{symbol}.json", {})
            dates = old_history.get("date") if isinstance(old_history, dict) else []

        attempts[symbol] = {
            **freshness,
            "article_count": len(combined),
            "history_days": len(dates) if isinstance(dates, list) else 0,
        }
        row = universe_by_symbol.get(symbol)
        if row is not None:
            row["news_count"] = len(combined)
            row["latest_article_at_utc"] = freshness["latest_article_at_utc"]
            row["history_available"] = history_ready(history_dir / f"{symbol}.json")
            if scores:
                row["sentiment"] = sum(scores) / len(scores)
        if index % 20 == 0:
            print(f"[COMPANY DATA] completed {index}/{len(targets)}", flush=True)

    atomic_json(
        attempts_path,
        {"schema_version": 1, "updated_at_utc": now.isoformat(), "symbols": attempts},
    )
    scorer.flush()
    result = coverage(companies, news_dir, history_dir, attempts)
    atomic_json(v5 / "company_data_coverage.json", result)

    if isinstance(universe_payload, dict):
        universe_payload["companies"] = universe_companies
        universe_payload["generated_at_utc"] = now.isoformat()
        universe_payload["news_artifact_count"] = result["news_ready_count"]
        universe_payload["history_artifact_count"] = result["history_ready_count"]
        universe_payload["company_data_coverage_rate"] = min(result["news_coverage_rate"], result["history_coverage_rate"])
        atomic_json(v5 / "universe.json", universe_payload)

    if batch_new_articles == 0:
        print("::warning::This batch retained no new news articles; existing coverage is not a fresh-news check.", flush=True)
    print(
        f"NEWS REFRESH | targets={len(targets)} nonempty_fetches={batch_nonempty_fetches} "
        f"new_articles={batch_new_articles} collector_errors={len(fetch_errors)} "
        f"companies_with_articles_in_last_7_days={result['news_recent_count']}"
    )
    print(
        f"COMPANY DATA FULFILLMENT OK | targets={len(targets)} news={result['news_ready_count']}/{result['company_count']} "
        f"history={result['history_ready_count']}/{result['company_count']} attempted={result['attempted_count']}/{result['company_count']}"
    )


if __name__ == "__main__":
    main()

